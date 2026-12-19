using System.Diagnostics.Metrics;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests;

/// <summary>
/// Cadence and metering tests for <see cref="LatticeWalGcScheduler"/> (issue
/// #1832): the bounded startup stagger, the per-tree interval that shortens
/// under backlog and relaxes when it clears, per-tree failure isolation, and
/// the instruments the WAL-reclamation measurement rigs read.
/// <para>
/// Everything is driven off an injected <see cref="VirtualTimeProvider"/>, so
/// no assertion depends on wall-clock time, thread-pool latency, or test
/// ordering. The scheduler observes backlog through
/// <see cref="LatticeWalGcReport.EntriesTrimmed"/> - what the collector's own
/// predicate found above the trim floor - so these tests change <i>when</i> a
/// pass runs and never what one is allowed to reclaim.
/// </para>
/// </summary>
[TestFixture]
[Category("Unit")]
public sealed partial class LatticeWalGcSchedulerCadenceTests
{
    private static readonly TimeSpan Ceiling = TimeSpan.FromHours(1);
    private static readonly TimeSpan Floor = TimeSpan.FromSeconds(30);

    /// <summary>
    /// A small but positive startup stagger for the cadence fixtures. It has to
    /// be positive: <c>Task.Delay(TimeSpan.Zero, ...)</c> completes without ever
    /// arming a timer, so a zero stagger would run the first pass during the
    /// service start rather than on a step the test drives.
    /// </summary>
    private static readonly TimeSpan Stagger = TimeSpan.FromSeconds(1);

    private static IOptionsMonitor<LatticeOptions> Monitor(LatticeOptions options)
    {
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.Get(Arg.Any<string>()).Returns(options);
        return monitor;
    }

    /// <summary>Options with the adaptive band pinned and a tiny stagger, for deterministic cadence assertions.</summary>
    private static LatticeOptions Adaptive(TimeSpan? floor = null, TimeSpan? ceiling = null) => new()
    {
        WalGcInterval = ceiling ?? Ceiling,
        WalGcMinInterval = floor ?? Floor,
        WalGcStartupDelay = Stagger,
    };

    private static IGrainFactory FactoryFor(Func<IReadOnlyList<string>> trees)
    {
        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetAllTreeIdsAsync().Returns(_ => Task.FromResult(trees()));
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        return factory;
    }

    private static IGrainFactory FactoryWithTrees(params string[] treeIds) =>
        FactoryFor(() => treeIds);

    private static LatticeWalGcScheduler CreateScheduler(
        IGrainFactory factory,
        ILatticeWalGc gc,
        LatticeOptions options,
        TimeProvider time,
        Orleans.Lattice.BPlusTree.Grains.SnapshotPinCensus? snapshotPins = null,
        Microsoft.Extensions.Logging.ILogger<LatticeWalGcScheduler>? logger = null,
        Orleans.Storage.IGrainStorage? leafStateStorage = null,
        Orleans.Lattice.BPlusTree.Grains.ILeafCursorReporter? cursorReporter = null,
        LatticeOptionsResolver? optionsResolver = null,
        IWalOrphanPinSweepCoordinator? orphanSweepCoordinator = null,
        Microsoft.Extensions.Logging.ILoggerFactory? loggerFactory = null)
        => new(
            factory,
            gc,
            Monitor(options),
            logger ?? Substitute.For<Microsoft.Extensions.Logging.ILogger<LatticeWalGcScheduler>>(),
            time,
            snapshotPins,
            leafStateStorage,
            cursorReporter,
            optionsResolver,
            orphanSweepCoordinator,
            loggerFactory);

    private static LatticeWalGcReport Report(
        long entriesTrimmed,
        long? retainedBytesAfter = null,
        long? byteCeiling = null,
        WalGcCursorFloorState cursorFloorState = WalGcCursorFloorState.Available,
        bool bytePressureOverThreshold = false,
        bool retainedBacklog = false,
        long? logicalRetainedBytes = null,
        bool ceilingUnsatisfiable = false) =>
        new("tree", null, null, null, null, 1, entriesTrimmed, byteCeiling, null, retainedBytesAfter,
            false, bytePressureOverThreshold, cursorFloorState, null, null, retainedBacklog,
            logicalRetainedBytes, ceilingUnsatisfiable);

    /// <summary>
    /// A pass that reclaimed nothing because an unusable durable materialiser
    /// pin disabled the cursor branch - the defect state of issue #2702. Byte
    /// for byte the same report a quiescent tree produces, apart from the one
    /// field that distinguishes them, which is the point: before that field
    /// existed the scheduler could not tell these two apart.
    /// </summary>
    private static LatticeWalGcReport BlockedReport() =>
        Report(entriesTrimmed: 0, cursorFloorState: WalGcCursorFloorState.BlockedByUnusablePin);

    private static Task Parked(Task parked) => parked.WaitAsync(TimeSpan.FromSeconds(30));

    /// <summary>
    /// Starts the scheduler and waits until it has armed its startup delay.
    /// <see cref="Microsoft.Extensions.Hosting.BackgroundService.StartAsync"/>
    /// does not guarantee that <c>ExecuteAsync</c> has reached its first delay
    /// by the time it returns, so every test synchronises on the arm event
    /// rather than assuming a synchronous start.
    /// </summary>
    private static async Task StartArmedAsync(LatticeWalGcScheduler scheduler, VirtualTimeProvider time)
    {
        var armed = time.NextTimerAsync();
        await scheduler.StartAsync(CancellationToken.None);
        await Parked(armed);
    }

    /// <summary>
    /// Starts the scheduler and drives it through its first pass, whatever
    /// startup stagger it drew, leaving it parked on its first cadence delay.
    /// The advance is by the exact offset the scheduler asked for, so the step
    /// is deterministic even when that offset is randomized.
    /// </summary>
    private static async Task StartAndRunFirstPassAsync(
        LatticeWalGcScheduler scheduler,
        VirtualTimeProvider time)
    {
        await StartArmedAsync(scheduler, time);
        await TickAsync(time);
    }

    /// <summary>Fires the currently parked delay and waits for the scheduler to park on the next one.</summary>
    private static async Task TickAsync(VirtualTimeProvider time)
    {
        var next = time.NextTimerAsync();
        time.Advance(time.LastScheduledDelay);
        await Parked(next);
    }

    // ---------------------------------------------------------------- startup

    [Test]
    public async Task ExecuteAsync_runs_the_first_pass_within_the_bounded_startup_window()
    {
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(0));
        var time = new VirtualTimeProvider();

        var options = new LatticeOptions
        {
            WalGcInterval = Ceiling,
            WalGcStartupDelay = TimeSpan.FromSeconds(30),
        };
        var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, options, time);

        await StartArmedAsync(scheduler, time);

        var startup = time.ScheduledDelays[0];
        Assert.Multiple(() =>
        {
            // The whole point of #1832: the first pass is in the low tens of
            // seconds, not the 30-to-60 minutes the old [interval/2, interval)
            // stagger produced at the default hourly cadence.
            Assert.That(startup, Is.GreaterThanOrEqualTo(TimeSpan.FromSeconds(15)),
                "the first pass must still clear the silo's activation window.");
            Assert.That(startup, Is.LessThan(TimeSpan.FromSeconds(30)),
                "the first pass must land inside the configured startup window.");
        });

        var parked = time.NextTimerAsync();
        time.Advance(TimeSpan.FromSeconds(30));
        await Parked(parked);

        await gc.Received().RunOnceAsync("alpha", Arg.Any<CancellationToken>());
        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_caps_the_startup_window_at_the_configured_interval()
    {
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(0));
        var time = new VirtualTimeProvider();

        // A host that asks for a 10-second cadence must not be made to wait a
        // 30-second startup window for its first pass.
        var options = new LatticeOptions
        {
            WalGcInterval = TimeSpan.FromSeconds(10),
            WalGcStartupDelay = TimeSpan.FromSeconds(30),
        };
        var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, options, time);

        await StartArmedAsync(scheduler, time);

        Assert.That(time.ScheduledDelays[0], Is.GreaterThanOrEqualTo(TimeSpan.FromSeconds(5))
            .And.LessThan(TimeSpan.FromSeconds(10)));

        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_zero_startup_delay_asks_for_no_stagger_at_all()
    {
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 4));
        var time = new VirtualTimeProvider();

        var options = new LatticeOptions
        {
            WalGcInterval = Ceiling,
            WalGcMinInterval = Floor,
            WalGcStartupDelay = TimeSpan.Zero,
        };
        var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, options, time);

        await StartArmedAsync(scheduler, time);

        // The documented opt-out. No stagger is awaited at all, so the very
        // first delay this scheduler ever arms is already its post-pass cadence
        // and the pass ran without the virtual clock moving by a single tick.
        Assert.That(time.ScheduledDelays[0], Is.EqualTo(Floor));
        await gc.Received(1).RunOnceAsync("alpha", Arg.Any<CancellationToken>());

        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_de_correlates_the_first_pass_across_schedulers()
    {
        const int Silos = 8;
        var schedulers = new List<LatticeWalGcScheduler>(Silos);
        var startupDelays = new List<TimeSpan>(Silos);
        var options = new LatticeOptions
        {
            WalGcInterval = Ceiling,
            WalGcStartupDelay = TimeSpan.FromSeconds(30),
        };

        try
        {
            for (var i = 0; i < Silos; i++)
            {
                var gc = Substitute.For<ILatticeWalGc>();
                gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(0));
                var time = new VirtualTimeProvider();
                var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, options, time);
                schedulers.Add(scheduler);

                await StartArmedAsync(scheduler, time);
                startupDelays.Add(time.ScheduledDelays[0]);
            }

            Assert.Multiple(() =>
            {
                // Every silo stays inside the window ...
                Assert.That(startupDelays, Is.All.GreaterThanOrEqualTo(TimeSpan.FromSeconds(15)));
                Assert.That(startupDelays, Is.All.LessThan(TimeSpan.FromSeconds(30)));

                // ... but identically configured silos must not align their first
                // fan-out, or a rolling restart reproduces the correlated I/O
                // storm the stagger exists to prevent. The offsets are drawn from
                // a continuous distribution, so identical draws across eight
                // silos are not a realistic outcome.
                Assert.That(
                    startupDelays.Distinct().Count(),
                    Is.GreaterThan(1),
                    "identically configured schedulers must draw independent startup offsets.");
            });
        }
        finally
        {
            foreach (var scheduler in schedulers)
            {
                await scheduler.StopAsync(CancellationToken.None);
            }
        }
    }

    // ---------------------------------------------------------------- cadence

    [Test]
    public async Task ExecuteAsync_holds_the_floor_while_a_backlog_is_being_reclaimed()
    {
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 5_000));
        var time = new VirtualTimeProvider();

        var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);

        // A tree that keeps reclaiming keeps being collected at the responsive
        // floor rather than waiting out the hourly ceiling.
        Assert.That(time.LastScheduledDelay, Is.EqualTo(Floor));
        for (var pass = 0; pass < 4; pass++)
        {
            await TickAsync(time);
            Assert.That(time.LastScheduledDelay, Is.EqualTo(Floor));
        }

        await gc.Received(5).RunOnceAsync("alpha", Arg.Any<CancellationToken>());
        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_relaxes_toward_the_interval_once_the_backlog_clears()
    {
        var trimmed = 5_000L;
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(Report(trimmed)));
        var time = new VirtualTimeProvider();

        var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        Assert.That(time.LastScheduledDelay, Is.EqualTo(Floor));

        // The log goes quiet: nothing is left above the trim floor.
        trimmed = 0;

        TimeSpan[] expected =
        [
            TimeSpan.FromMinutes(1),
            TimeSpan.FromMinutes(2),
            TimeSpan.FromMinutes(4),
            TimeSpan.FromMinutes(8),
            TimeSpan.FromMinutes(16),
            TimeSpan.FromMinutes(32),
        ];
        foreach (var interval in expected)
        {
            await TickAsync(time);
            Assert.That(time.LastScheduledDelay, Is.EqualTo(interval));
        }

        // ... and settles at the configured ceiling, never above it.
        await TickAsync(time);
        Assert.That(time.LastScheduledDelay, Is.EqualTo(Ceiling));
        await TickAsync(time);
        Assert.That(time.LastScheduledDelay, Is.EqualTo(Ceiling),
            "the configured interval is the upper bound on the quiet-path tick.");

        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_snaps_back_to_the_floor_when_a_backlog_returns()
    {
        var trimmed = 0L;
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(Report(trimmed)));
        var time = new VirtualTimeProvider();

        var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);

        // Let the tree relax well away from the floor first.
        await TickAsync(time);
        await TickAsync(time);
        Assert.That(time.LastScheduledDelay, Is.EqualTo(TimeSpan.FromMinutes(4)));

        // Writes resume and the next pass finds backlog above the trim floor.
        trimmed = 1;
        await TickAsync(time);

        Assert.That(time.LastScheduledDelay, Is.EqualTo(Floor),
            "a growing log must be collected promptly rather than waiting out the relaxed interval.");

        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_a_throwing_tree_does_not_stall_the_pass_or_the_cadence()
    {
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync("wedged", Arg.Any<CancellationToken>())
            .Returns<Task<LatticeWalGcReport>>(_ => throw new InvalidOperationException("wal wedged"));
        gc.RunOnceAsync("healthy", Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 42));
        var time = new VirtualTimeProvider();

        var scheduler = CreateScheduler(FactoryWithTrees("wedged", "healthy"), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);

        // The wedged tree is visited first and throws; the healthy sibling is
        // still collected in the same pass, and the wedged tree's own backoff
        // does not push the silo's cadence off the healthy tree's floor.
        await gc.Received(1).RunOnceAsync("healthy", Arg.Any<CancellationToken>());
        Assert.That(time.LastScheduledDelay, Is.EqualTo(Floor));

        for (var pass = 1; pass <= 3; pass++)
        {
            await TickAsync(time);
            Assert.That(time.LastScheduledDelay, Is.EqualTo(Floor),
                "one wedged tree must never stall the cadence for the rest.");
        }

        await gc.Received(4).RunOnceAsync("healthy", Arg.Any<CancellationToken>());
        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_a_busy_tree_keeps_its_floor_while_an_idle_sibling_relaxes()
    {
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync("idle", Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 0));
        gc.RunOnceAsync("busy", Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 9));
        var time = new VirtualTimeProvider();

        var scheduler = CreateScheduler(FactoryWithTrees("idle", "busy"), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);

        // Pass 1 collects both. The idle tree relaxes to 60s, the busy one stays
        // at the 30s floor, so the silo wakes on the busy tree's schedule.
        Assert.That(time.LastScheduledDelay, Is.EqualTo(Floor));

        await TickAsync(time);

        Assert.That(time.LastScheduledDelay, Is.EqualTo(Floor));
        await gc.Received(2).RunOnceAsync("busy", Arg.Any<CancellationToken>());
        await gc.Received(1).RunOnceAsync("idle", Arg.Any<CancellationToken>());

        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_zero_min_interval_restores_a_fixed_interval_tick()
    {
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 5_000));
        var time = new VirtualTimeProvider();

        // The documented kill switch: no adaptive band, just the configured tick.
        var options = new LatticeOptions
        {
            WalGcInterval = Ceiling,
            WalGcMinInterval = TimeSpan.Zero,
            WalGcStartupDelay = Stagger,
        };
        var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, options, time);

        await StartAndRunFirstPassAsync(scheduler, time);
        Assert.That(time.LastScheduledDelay, Is.EqualTo(Ceiling));

        await TickAsync(time);
        Assert.That(time.LastScheduledDelay, Is.EqualTo(Ceiling),
            "with the adaptive cadence disabled a reclaiming tree must still tick at the fixed interval.");

        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_min_interval_above_the_interval_is_clamped_to_the_interval()
    {
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 1));
        var time = new VirtualTimeProvider();

        var options = new LatticeOptions
        {
            WalGcInterval = TimeSpan.FromMinutes(5),
            WalGcMinInterval = TimeSpan.FromHours(2),
            WalGcStartupDelay = Stagger,
        };
        var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, options, time);

        await StartAndRunFirstPassAsync(scheduler, time);
        Assert.That(time.LastScheduledDelay, Is.EqualTo(TimeSpan.FromMinutes(5)),
            "a floor above the ceiling is meaningless and collapses the band to the interval.");

        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_collects_a_newly_registered_tree_on_the_pass_it_first_appears()
    {
        var trees = new List<string> { "alpha" };
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 3));
        var time = new VirtualTimeProvider();

        var scheduler = CreateScheduler(FactoryFor(() => trees.ToArray()), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);

        trees.Add("gamma");
        await TickAsync(time);

        // A tree that was not registered when the previous pass ran must not
        // have to wait out an interval it was never scheduled in.
        await gc.Received(1).RunOnceAsync("gamma", Arg.Any<CancellationToken>());
        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_stops_collecting_a_tree_the_registry_no_longer_reports()
    {
        var trees = new List<string> { "alpha", "retired" };
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 3));
        var time = new VirtualTimeProvider();

        var scheduler = CreateScheduler(FactoryFor(() => trees.ToArray()), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        await gc.Received(1).RunOnceAsync("retired", Arg.Any<CancellationToken>());

        trees.Remove("retired");
        await TickAsync(time);
        await TickAsync(time);

        await gc.Received(1).RunOnceAsync("retired", Arg.Any<CancellationToken>());
        await gc.Received(3).RunOnceAsync("alpha", Arg.Any<CancellationToken>());
        await scheduler.StopAsync(CancellationToken.None);
    }

    // --------------------------------------------------------------- metering

    [Test]
    public async Task ExecuteAsync_publishes_a_reclaimed_pass_outcome_and_the_selected_interval()
    {
        const string Tree = "walgc-metering-reclaimed";
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 12));
        var time = new VirtualTimeProvider();

        using var passes = new InstrumentRecorder(LatticeMetrics.WalGcPasses, Tree);
        using var intervals = new InstrumentRecorder(LatticeMetrics.WalGcInterval, Tree);

        var scheduler = CreateScheduler(FactoryWithTrees(Tree), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        await scheduler.StopAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(passes.Counted, Has.Count.EqualTo(1));
            Assert.That(passes.Counted[0].Value, Is.EqualTo(1));
            Assert.That(passes.Counted[0].Tag(LatticeMetrics.TagOutcome), Is.EqualTo("reclaimed"));
            Assert.That(intervals.Measurements, Has.Count.EqualTo(1));
            Assert.That(intervals.Measurements[0].Value, Is.EqualTo(Floor.TotalSeconds));
        });
    }

    [Test]
    public async Task ExecuteAsync_publishes_an_idle_pass_outcome_and_the_relaxed_interval()
    {
        const string Tree = "walgc-metering-idle";
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 0));
        var time = new VirtualTimeProvider();

        using var passes = new InstrumentRecorder(LatticeMetrics.WalGcPasses, Tree);
        using var intervals = new InstrumentRecorder(LatticeMetrics.WalGcInterval, Tree);

        var scheduler = CreateScheduler(FactoryWithTrees(Tree), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        await scheduler.StopAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(passes.Counted, Has.Count.EqualTo(1));
            Assert.That(passes.Counted[0].Tag(LatticeMetrics.TagOutcome), Is.EqualTo("idle"));
            Assert.That(intervals.Measurements[0].Value, Is.EqualTo(TimeSpan.FromMinutes(1).TotalSeconds));
        });
    }

    [Test]
    public async Task ExecuteAsync_publishes_a_failed_pass_outcome_when_a_tree_throws()
    {
        const string Tree = "walgc-metering-failed";
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Tree, Arg.Any<CancellationToken>())
            .Returns<Task<LatticeWalGcReport>>(_ => throw new InvalidOperationException("wal wedged"));
        var time = new VirtualTimeProvider();

        using var passes = new InstrumentRecorder(LatticeMetrics.WalGcPasses, Tree);
        using var backlog = new InstrumentRecorder(LatticeMetrics.WalGcBacklogBytes, Tree);

        var scheduler = CreateScheduler(FactoryWithTrees(Tree), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        await scheduler.StopAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(passes.Counted, Has.Count.EqualTo(1));
            Assert.That(passes.Counted[0].Tag(LatticeMetrics.TagOutcome), Is.EqualTo("failed"),
                "a wedged tree must be visible as a failed pass rather than an idle one.");
            Assert.That(backlog.Measurements, Is.Empty);
        });
    }

    [Test]
    public async Task ExecuteAsync_publishes_backlog_bytes_when_the_provider_accounts_bytes()
    {
        const string Tree = "walgc-metering-backlog";
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(Report(entriesTrimmed: 7, retainedBytesAfter: 4_096));
        var time = new VirtualTimeProvider();

        using var backlog = new InstrumentRecorder(LatticeMetrics.WalGcBacklogBytes, Tree);

        var scheduler = CreateScheduler(FactoryWithTrees(Tree), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        await scheduler.StopAsync(CancellationToken.None);

        Assert.That(backlog.Measurements, Has.Count.EqualTo(1));
        Assert.That(backlog.Measurements[0].Value, Is.EqualTo(4_096));
    }

    [Test]
    public async Task ExecuteAsync_omits_backlog_bytes_when_the_provider_does_not_account_bytes()
    {
        const string Tree = "walgc-metering-no-byte-accounting";
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(Report(entriesTrimmed: 7, retainedBytesAfter: null));
        var time = new VirtualTimeProvider();

        using var backlog = new InstrumentRecorder(LatticeMetrics.WalGcBacklogBytes, Tree);
        using var unavailable = new InstrumentRecorder(LatticeMetrics.WalGcBacklogBytesUnavailable, Tree);

        var scheduler = CreateScheduler(FactoryWithTrees(Tree), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        await scheduler.StopAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            // Byte accounting is a provider capability, and its absence is a
            // defined branch: nothing is recorded on the backlog histogram ...
            Assert.That(backlog.Measurements, Is.Empty);

            // ... and the branch states itself on its own series. It used to be
            // knowable only by inferring it from the pass counter having a
            // series while the backlog histogram did not, and an inference from
            // silence is exactly the step that produced a wrong, retracted
            // root-cause diagnosis on this repository (issues #2692, #2694).
            Assert.That(unavailable.Measurements, Has.Count.EqualTo(1));
            Assert.That(
                unavailable.Measurements[0].Tag(LatticeMetrics.TagReason),
                Is.EqualTo("policy_disabled"),
                "no configured byte ceiling means the policy is off, which is the operator's lever");
        });
    }

    [Test]
    public async Task ExecuteAsync_backlog_bytes_unavailable_names_an_unsupported_provider()
    {
        const string Tree = "walgc-metering-provider-unsupported";
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(Report(entriesTrimmed: 7, retainedBytesAfter: null, byteCeiling: 1_048_576));
        var time = new VirtualTimeProvider();

        using var unavailable = new InstrumentRecorder(LatticeMetrics.WalGcBacklogBytesUnavailable, Tree);

        var scheduler = CreateScheduler(FactoryWithTrees(Tree), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        await scheduler.StopAsync(CancellationToken.None);

        Assert.That(unavailable.Measurements, Has.Count.EqualTo(1));
        Assert.That(
            unavailable.Measurements[0].Tag(LatticeMetrics.TagReason),
            Is.EqualTo("provider_unsupported"),
            "a ceiling is configured, so the policy is on and the provider is the thing to change");
    }

    [Test]
    public async Task ExecuteAsync_does_not_report_backlog_bytes_unavailable_when_bytes_are_measured()
    {
        const string Tree = "walgc-metering-bytes-measured";
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(Report(entriesTrimmed: 7, retainedBytesAfter: 4_096, byteCeiling: 1_048_576));
        var time = new VirtualTimeProvider();

        using var backlog = new InstrumentRecorder(LatticeMetrics.WalGcBacklogBytes, Tree);
        using var unavailable = new InstrumentRecorder(LatticeMetrics.WalGcBacklogBytesUnavailable, Tree);

        var scheduler = CreateScheduler(FactoryWithTrees(Tree), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        await scheduler.StopAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            // The positive arm is asserted in the same test on purpose: an
            // Is.Empty on its own passes just as well when the pass never ran
            // at all, so it needs a witness that this pass did measure bytes.
            Assert.That(backlog.Measurements, Has.Count.EqualTo(1));
            Assert.That(backlog.Measurements[0].Value, Is.EqualTo(4_096));
            Assert.That(unavailable.Measurements, Is.Empty);
        });
    }

    [Test]
    public async Task ExecuteAsync_zero_primes_the_wal_retention_counters_for_each_tree()
    {
        const string Tree = "walgc-metering-priming";
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(Report(entriesTrimmed: 0));
        var time = new VirtualTimeProvider();

        using var shed = new InstrumentRecorder(LatticeMetrics.MaterialiserPinReportsShed, Tree);
        var census = new Orleans.Lattice.BPlusTree.Grains.SnapshotPinCensus();
        using var pins = new GaugeRecorder(LatticeMetrics.SnapshotPinsGaugeName, Tree);

        var scheduler = CreateScheduler(FactoryWithTrees(Tree), gc, Adaptive(), time, census);
        await StartAndRunFirstPassAsync(scheduler, time);
        await scheduler.StopAsync(CancellationToken.None);

        // A Counter exports no series until its first Add, and an observable
        // gauge exports none until its callback yields a measurement for the
        // tree - so a tree that has never shed a pin report and never held a
        // snapshot pin was silent on both, indistinguishable from a dead
        // subsystem (issue #2694). The counter is primed with a zero Add; the
        // gauge is primed by registering the tree, which makes its callback
        // emit an explicit zero. Neither perturbs the value.
        var observed = pins.Scrape();
        Assert.Multiple(() =>
        {
            Assert.That(shed.Measurements, Has.Count.EqualTo(1));
            Assert.That(shed.Measurements[0].Value, Is.Zero);
            Assert.That(observed, Has.Count.EqualTo(1));
            Assert.That(observed[0].Value, Is.Zero);
        });
    }

    [Test]
    public async Task ExecuteAsync_zero_primes_a_tree_only_once_across_passes()
    {
        const string Tree = "walgc-metering-priming-idempotent";
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(Report(entriesTrimmed: 0));
        var time = new VirtualTimeProvider();

        using var shed = new InstrumentRecorder(LatticeMetrics.MaterialiserPinReportsShed, Tree);

        var scheduler = CreateScheduler(FactoryWithTrees(Tree), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        var parked = time.NextTimerAsync();
        time.Advance(time.LastScheduledDelay);
        await Parked(parked);
        await scheduler.StopAsync(CancellationToken.None);

        Assert.That(shed.Measurements, Has.Count.EqualTo(1),
            "priming exists to create the series once, not to add a zero on every pass");
    }

    [Test]
    public async Task ExecuteAsync_metering_carries_the_tree_and_derived_tenant_dimensions()
    {
        const string Tree = "walgc-metering-tenant";
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(Report(entriesTrimmed: 1, retainedBytesAfter: 64));
        var time = new VirtualTimeProvider();

        using var passes = new InstrumentRecorder(LatticeMetrics.WalGcPasses, Tree);
        using var intervals = new InstrumentRecorder(LatticeMetrics.WalGcInterval, Tree);
        using var backlog = new InstrumentRecorder(LatticeMetrics.WalGcBacklogBytes, Tree);

        var scheduler = CreateScheduler(FactoryWithTrees(Tree), gc, Adaptive(), time);
        await StartAndRunFirstPassAsync(scheduler, time);
        await scheduler.StopAsync(CancellationToken.None);

        foreach (var recorder in new[] { passes, intervals, backlog })
        {
            Assert.That(recorder.Measurements, Is.Not.Empty);
            var measurement = recorder.Measurements[0];
            Assert.Multiple(() =>
            {
                Assert.That(measurement.Tag(LatticeMetrics.TagTree), Is.EqualTo(Tree));
                Assert.That(
                    measurement.Tag(LatticeTenantLabel.TagTenant),
                    Is.EqualTo(LatticeTenantLabel.DefaultTenant),
                    "every emission site must carry the derived tenant dimension.");
            });
        }
    }

    // ---------------------------------------------- out-of-range cadence knobs

    [Test]
    public async Task ExecuteAsync_an_interval_that_overflows_the_tick_space_does_not_busy_loop()
    {
        var gc = Substitute.For<ILatticeWalGc>();
        // A reclaiming pass sets the tree's next interval to the floor. With the
        // band pinned at TimeSpan.MaxValue, "now + interval" would overflow the
        // signed-tick space to a past instant, marking the tree due on every
        // pass: earliestDueTicks goes negative, the pass returns TimeSpan.Zero,
        // and the scheduler spins. The saturating due-time keeps the wait real.
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 1));
        var time = new VirtualTimeProvider();

        // WalGcInterval / WalGcMinInterval carry no upper bound and are not
        // validated, so TimeSpan.MaxValue is a reachable configuration.
        var options = new LatticeOptions
        {
            WalGcInterval = TimeSpan.MaxValue,
            WalGcMinInterval = TimeSpan.MaxValue,
            WalGcStartupDelay = TimeSpan.Zero,
        };
        var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, options, time);

        await StartArmedAsync(scheduler, time);

        // The distinguishing symptom of the overflow bug is a zero-wait busy
        // loop, which never arms a timer at all (StartArmedAsync would then time
        // out). A real positive wait is the fix.
        Assert.That(time.LastScheduledDelay, Is.GreaterThan(TimeSpan.Zero),
            "an interval near TimeSpan.MaxValue must schedule far ahead, never collapse to a zero-wait busy loop.");

        await scheduler.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task ExecuteAsync_a_wait_beyond_the_timer_ceiling_is_clamped_rather_than_faulting_the_host()
    {
        var gc = Substitute.For<ILatticeWalGc>();
        gc.RunOnceAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(Report(entriesTrimmed: 1));
        var time = new VirtualTimeProvider();

        // 60 days is a valid tick sum (no overflow) but past the ~49.71-day
        // ceiling Task.Delay accepts, so an unclamped wait would throw
        // ArgumentOutOfRangeException out of ExecuteAsync and, because the
        // scheduler is a BackgroundService under the default StopHost, take the
        // whole silo down. The clamp turns it into a finite, valid delay.
        var options = new LatticeOptions
        {
            WalGcInterval = TimeSpan.FromDays(60),
            WalGcMinInterval = TimeSpan.FromDays(60),
            WalGcStartupDelay = TimeSpan.Zero,
        };
        var scheduler = CreateScheduler(FactoryWithTrees("alpha"), gc, options, time);

        await StartArmedAsync(scheduler, time);

        var timerCeiling = TimeSpan.FromMilliseconds(uint.MaxValue - 1);
        Assert.That(time.LastScheduledDelay, Is.EqualTo(timerCeiling),
            "a cadence wait past the timer ceiling must be clamped to it, not allowed to fault the host.");

        await scheduler.StopAsync(CancellationToken.None);
    }

    /// <summary>One captured measurement: its value coerced to <see cref="double"/> and the tags it carried.</summary>
    private sealed record Captured(double Value, KeyValuePair<string, object?>[] Tags)
    {
        public object? Tag(string key)
        {
            foreach (var tag in Tags)
            {
                if (string.Equals(tag.Key, key, StringComparison.Ordinal))
                {
                    return tag.Value;
                }
            }

            return null;
        }
    }

    /// <summary>
    /// Captures <see cref="long"/> and <see cref="double"/> measurements recorded
    /// on one instrument, filtered to a single tree.
    /// <para>
    /// The Lattice meter is a process-wide static, so a listener also observes
    /// measurements from any fixture running concurrently. Matching the
    /// instrument by reference and keeping only the measurements carrying a
    /// test-unique tree id makes these assertions immune to that.
    /// </para>
    /// </summary>
    private sealed class InstrumentRecorder : IDisposable
    {
        private readonly List<Captured> _measurements = [];
        private readonly object _gate = new();
        private readonly MeterListener _listener;
        private readonly string _tree;

        public InstrumentRecorder(Instrument instrument, string tree)
        {
            ArgumentNullException.ThrowIfNull(instrument);

            _tree = tree;
            _listener = new MeterListener
            {
                InstrumentPublished = (published, listener) =>
                {
                    if (ReferenceEquals(published, instrument))
                    {
                        listener.EnableMeasurementEvents(published);
                    }
                },
            };

            _listener.SetMeasurementEventCallback<long>((_, value, tags, _) => Capture(value, tags));
            _listener.SetMeasurementEventCallback<double>((_, value, tags, _) => Capture(value, tags));
            _listener.Start();
        }

        public IReadOnlyList<Captured> Measurements
        {
            get { lock (_gate) { return _measurements.ToArray(); } }
        }

        /// <summary>
        /// The measurements that record a real event, excluding zero-valued
        /// priming observations.
        /// <para>
        /// A Counter publishes no series until its first <c>Add</c>, so several
        /// WAL-retention series are deliberately primed with a zero so that
        /// their absence means "not reporting" and a flat zero means "measured,
        /// never happened" (issues #2694 and #2702). A primed zero is a real
        /// measurement and a listener sees it, but it is not an occurrence of
        /// the thing being counted - so a fixture asserting "exactly one idle
        /// pass" filters it out rather than loosening its count.
        /// </para>
        /// </summary>
        public IReadOnlyList<Captured> Counted
        {
            get { lock (_gate) { return _measurements.Where(m => m.Value != 0).ToArray(); } }
        }

        public void Dispose() => _listener.Dispose();

        private void Capture(double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            var captured = tags.ToArray();
            foreach (var tag in captured)
            {
                if (string.Equals(tag.Key, LatticeMetrics.TagTree, StringComparison.Ordinal)
                    && string.Equals(tag.Value as string, _tree, StringComparison.Ordinal))
                {
                    lock (_gate) { _measurements.Add(new Captured(value, captured)); }
                    return;
                }
            }
        }
    }

    /// <summary>
    /// Captures the observations an <see cref="ObservableGauge{T}"/> emits for a
    /// single tree, on demand.
    /// <para>
    /// An observable instrument records nothing until something scrapes it, so
    /// unlike <see cref="InstrumentRecorder"/> this one exposes
    /// <see cref="Scrape"/> rather than accumulating passively. Matching is by
    /// instrument <i>name</i> on the Lattice meter: the gauge is created inside
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.SnapshotPinCensus"/> and is not reachable as a static field,
    /// and a name-based match is also what keeps the listener clear of the
    /// static-initialiser re-entrancy hazard documented on
    /// <see cref="Orleans.Lattice.Testing.MeterListening"/>.
    /// </para>
    /// </summary>
    private sealed class GaugeRecorder : IDisposable
    {
        private readonly List<Captured> _observations = [];
        private readonly object _gate = new();
        private readonly MeterListener _listener;
        private readonly string _tree;

        public GaugeRecorder(string instrumentName, string tree)
        {
            _tree = tree;
            _listener = Orleans.Lattice.Testing.MeterListening.StartForMeter(
                LatticeMetrics.Meter,
                [instrumentName],
                listener => listener.SetMeasurementEventCallback<long>(
                    (_, value, tags, _) => Capture(value, tags)));
        }

        /// <summary>Forces one observation round and returns what this tree reported.</summary>
        public IReadOnlyList<Captured> Scrape()
        {
            lock (_gate) { _observations.Clear(); }
            _listener.RecordObservableInstruments();
            lock (_gate) { return _observations.ToArray(); }
        }

        public void Dispose() => _listener.Dispose();

        private void Capture(long value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            var captured = tags.ToArray();
            foreach (var tag in captured)
            {
                if (string.Equals(tag.Key, LatticeMetrics.TagTree, StringComparison.Ordinal)
                    && string.Equals(tag.Value as string, _tree, StringComparison.Ordinal))
                {
                    lock (_gate) { _observations.Add(new Captured(value, captured)); }
                    return;
                }
            }
        }
    }
}
