using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// The estate load input evaluator (epic #6907, item #6911): every window it
/// reads what each storage target recorded and reports the target to the
/// governor, tripped on the most specific input that holds or clean otherwise.
/// Tallies here are test-owned rather than the process-wide recorder's, so no
/// other test's calls reach a window.
/// </summary>
[TestFixture]
public sealed partial class EstateLoadInputEvaluatorTests
{
    private const string Tree = "s3-evaluator-tree";

    private static readonly TimeSpan Window = EstateLoadTargetMachine.WindowLength;
    private static readonly TimeSpan Recovery = LatticeOptions.DefaultEstateLoadSheddingRecoveryWindow;
    private static readonly long Fast = Stopwatch.Frequency / 1000;

    private static readonly StorageTargetKey AccountA = Account("a");
    private static readonly StorageTargetKey AccountB = Account("b");

    private static long Stall => StoragePressureRecorder.StallThresholdTicks;

    private static StorageTargetKey Account(string name)
    {
        Assert.That(StorageTargetKey.TryForAccount(Identity(name), out var key), Is.True);
        return key;
    }

    private static string Identity(string name) => "s3-" + name + ".table.core.windows.net";

    private static StoragePressureTally Tally(StorageTargetKey target) => new(target);

    private static EstateLoadInputEvaluator Create(
        IEstateLoadInput input,
        StoragePressureTally[] tallies,
        StorageTargetResolver? targets = null,
        WalAcutePartitionLedger? ledger = null,
        Action<LatticeOptions>? configure = null,
        TimeProvider? time = null)
    {
        var options = new LatticeOptions();
        configure?.Invoke(options);
        return new EstateLoadInputEvaluator(
            options,
            input,
            targets,
            ledger,
            NullLogger<EstateLoadInputEvaluator>.Instance,
            time ?? new VirtualTimeProvider(),
            () => tallies);
    }

    private static EstateLoadGovernor Governor(TimeProvider time) =>
        new(new LatticeOptions(), NullLogger<EstateLoadGovernor>.Instance, time);

    [TestCase(50, 1, true)]
    [TestCase(100, 1, true)]
    [TestCase(200, 1, false)]
    [TestCase(49, 49, false)]
    public void Throttle_trips_at_one_percent_of_at_least_fifty_requests(int requests, int retries, bool trips)
    {
        var input = new RecordingInput();
        var tally = Tally(AccountA);
        using var evaluator = Create(input, [tally]);
        for (var i = 0; i < requests; i++)
            tally.Record(StorageCallKind.Request, Fast, failed: false);
        for (var i = 0; i < retries; i++)
            tally.NoteRetry(503);

        evaluator.EvaluateWindow();

        if (trips)
        {
            Assert.That(input.Trips, Is.EqualTo(new[]
            {
                (AccountA, EstateLoadCause.Throttle, (string?)$"{retries} of {requests} storage requests were retried for throttling or unavailability"),
            }));
        }
        else
        {
            Assert.That(input.Trips, Is.Empty);
            Assert.That(input.Cleans, Is.EqualTo(new[] { AccountA }));
        }
    }

    [TestCase((int)StorageCallKind.Request)]
    [TestCase((int)StorageCallKind.Foreground)]
    [TestCase((int)StorageCallKind.Background)]
    public void A_stall_of_any_kind_of_call_trips_its_target(int kind)
    {
        var input = new RecordingInput();
        var tally = Tally(AccountA);
        using var evaluator = Create(input, [tally]);
        tally.Record((StorageCallKind)kind, Stall, failed: false);

        evaluator.EvaluateWindow();

        var trip = input.Trips.Single();
        Assert.Multiple(() =>
        {
            Assert.That(trip.Target, Is.EqualTo(AccountA));
            Assert.That(trip.Cause, Is.EqualTo(EstateLoadCause.StorageStall));
            Assert.That(trip.Evidence, Does.StartWith("1 storage call(s) took at least "));
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public void A_failed_background_call_trips_a_background_stall(bool slow)
    {
        var input = new RecordingInput();
        var tally = Tally(AccountA);
        using var evaluator = Create(input, [tally]);
        tally.Record(StorageCallKind.Background, slow ? Stall : Fast, failed: true);

        evaluator.EvaluateWindow();

        Assert.That(input.Trips, Is.EqualTo(new[]
        {
            (AccountA, EstateLoadCause.BackgroundStall, (string?)"1 background storage call(s) failed"),
        }), slow ? "a failure that also stalled names the more specific input" : "a fast failure is still a failure");
    }

    [TestCase((int)StorageCallKind.Request)]
    [TestCase((int)StorageCallKind.Foreground)]
    public void A_fast_failed_request_or_foreground_call_is_not_an_input(int kind)
    {
        var input = new RecordingInput();
        var tally = Tally(AccountA);
        using var evaluator = Create(input, [tally]);
        tally.Record((StorageCallKind)kind, Fast, failed: true);

        evaluator.EvaluateWindow();

        Assert.That(input.Trips, Is.Empty);
        Assert.That(input.Cleans, Is.EqualTo(new[] { AccountA }));
    }

    [Test]
    public void Each_window_judges_only_the_calls_recorded_in_it()
    {
        var input = new RecordingInput();
        var tally = Tally(AccountA);
        using var evaluator = Create(input, [tally]);
        tally.Record(StorageCallKind.Foreground, Stall, failed: false);
        evaluator.EvaluateWindow();

        evaluator.EvaluateWindow();

        Assert.That(input.Trips, Has.Count.EqualTo(1));
        Assert.That(input.Cleans, Is.EqualTo(new[] { AccountA }), "the stall was the first window's, not the second's");
    }

    [Test]
    public void A_target_first_recorded_after_a_window_is_judged_on_everything_it_holds()
    {
        var input = new RecordingInput();
        var a = Tally(AccountA);
        var current = new[] { a };
        using var evaluator = new EstateLoadInputEvaluator(
            new LatticeOptions(), input, null, null, NullLogger<EstateLoadInputEvaluator>.Instance, new VirtualTimeProvider(), () => current);
        evaluator.EvaluateWindow();
        var b = Tally(AccountB);
        b.Record(StorageCallKind.Request, Stall, failed: false);
        current = [a, b];

        evaluator.EvaluateWindow();

        Assert.That(input.Trips.Select(trip => (trip.Target, trip.Cause)), Is.EqualTo(new[] { (AccountB, EstateLoadCause.StorageStall) }));
    }

    [Test]
    public void A_stall_on_account_A_never_sheds_account_B()
    {
        var time = new VirtualTimeProvider();
        using var governor = Governor(time);
        var a = Tally(AccountA);
        var b = Tally(AccountB);
        using var evaluator = Create(governor, [a, b], time: time);
        a.Record(StorageCallKind.Foreground, Stall, failed: false);
        for (var i = 0; i < 100; i++)
            b.Record(StorageCallKind.Request, Fast, failed: false);

        evaluator.EvaluateWindow();

        Assert.Multiple(() =>
        {
            Assert.That(governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Shedding));
            Assert.That(governor.GetState(AccountB), Is.EqualTo(EstateLoadState.Normal));
            Assert.That(governor.TryAdmit(EstateWorkKind.WalGcPass, AccountB, null).MayRun, Is.True);
        });
    }

    [TestCase(false, (int)EstateLoadState.Resuming)]
    [TestCase(true, (int)EstateLoadState.Shedding)]
    public void A_clean_window_counts_toward_recovery(bool tripsAgain, int expected)
    {
        var time = new VirtualTimeProvider();
        using var governor = Governor(time);
        var tally = Tally(AccountA);
        using var evaluator = Create(governor, [tally], time: time);
        tally.Record(StorageCallKind.Foreground, Stall, failed: false);
        evaluator.EvaluateWindow();
        Assert.That(governor.GetState(AccountA), Is.EqualTo(EstateLoadState.Shedding));

        var windows = (int)(Recovery / Window);
        for (var window = 1; window <= windows; window++)
        {
            time.Advance(Window);
            if (tripsAgain && window == windows - 1)
                tally.Record(StorageCallKind.Foreground, Stall, failed: false);

            evaluator.EvaluateWindow();
        }

        Assert.That(governor.GetState(AccountA), Is.EqualTo((EstateLoadState)expected),
            tripsAgain ? "a tripped window restarts the recovery window" : "clean windows reach recovery on time");
    }

    [Test]
    public async Task An_idle_window_allocates_nothing()
    {
        var time = new VirtualTimeProvider();
        using var governor = Governor(time);
        var a = Tally(AccountA);
        var b = Tally(AccountB);
        a.Record(StorageCallKind.Foreground, Fast, failed: false);
        b.Record(StorageCallKind.Request, Fast, failed: false);
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        var targets = await PlacedResolverAsync(Identity("a"), Identity("b"));
        using var evaluator = Create(governor, [a, b], targets, ledger, time: time);
        evaluator.EvaluateWindow();

        var growth = AllocationProbe.Growth(
            _ => evaluator,
            (probe, windows) =>
            {
                for (var i = 0; i < windows; i++)
                    probe.EvaluateWindow();

                AllocationProbe.ScalarSink += governor.NonNormalTargetCount;
            },
            smallSize: 100,
            largeSize: 10_000);

        Assert.That(growth, Is.Zero);
    }

    [Test]
    [NonParallelizable]
    public async Task StartAsync_binds_the_stall_threshold_and_judges_a_window_every_five_seconds_until_stopped()
    {
        var time = new VirtualTimeProvider();
        var input = new RecordingInput();
        var tally = Tally(AccountA);
        var ledger = new WalAcutePartitionLedger();
        var evaluator = Create(
            input, [tally], await PlacedResolverAsync(), ledger, o => o.EstateStorageStallThreshold = TimeSpan.FromSeconds(3), time);
        try
        {
            await evaluator.StartAsync(CancellationToken.None);
            tally.Record(StorageCallKind.Background, Stopwatch.Frequency * 4, failed: false);
            time.Advance(Window);
            var tripsWhileRunning = input.Trips.Count;

            await evaluator.StopAsync(CancellationToken.None);
            tally.Record(StorageCallKind.Background, Stopwatch.Frequency * 4, failed: false);
            time.Advance(Window);

            Assert.Multiple(() =>
            {
                Assert.That(StoragePressureRecorder.StallThreshold, Is.EqualTo(TimeSpan.FromSeconds(3)).Within(TimeSpan.FromTicks(1)));
                Assert.That(ledger.IsEnabled, Is.True);
                Assert.That(time.ScheduledDelays, Is.EqualTo(new[] { Window, Window }), "armed at start, re-armed after the window");
                Assert.That(tripsWhileRunning, Is.EqualTo(1), "a 4 s call stalls under the bound 3 s threshold");
                Assert.That(input.Trips, Has.Count.EqualTo(1), "a stopped evaluator judges no further window");
            });
        }
        finally
        {
            evaluator.Dispose();
            StoragePressureRecorder.ResetStallThresholdForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public async Task A_disabled_evaluator_binds_nothing_enables_nothing_and_arms_no_timer()
    {
        var time = new VirtualTimeProvider();
        var ledger = new WalAcutePartitionLedger();
        using var evaluator = Create(
            new RecordingInput(),
            [Tally(AccountA)],
            await PlacedResolverAsync(),
            ledger,
            o =>
            {
                o.EstateLoadSheddingEnabled = false;
                o.EstateStorageStallThreshold = TimeSpan.FromSeconds(3);
            },
            time);

        await evaluator.StartAsync(CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(time.TimersCreated, Is.Zero);
            Assert.That(ledger.IsEnabled, Is.False);
            Assert.That(StoragePressureRecorder.StallThreshold, Is.EqualTo(StoragePressureRecorder.DefaultStallThreshold).Within(TimeSpan.FromTicks(1)));
        });
    }

    [Test]
    [NonParallelizable]
    public async Task Calls_recorded_before_start_are_never_judged()
    {
        var input = new RecordingInput();
        var tally = Tally(AccountA);
        tally.Record(StorageCallKind.Background, Stall, failed: true);
        var evaluator = Create(input, [tally]);
        try
        {
            await evaluator.StartAsync(CancellationToken.None);

            evaluator.EvaluateWindow();

            Assert.That(input.Trips, Is.Empty);
            Assert.That(input.Cleans, Is.EqualTo(new[] { AccountA }));
        }
        finally
        {
            evaluator.Dispose();
            StoragePressureRecorder.ResetStallThresholdForTest();
        }
    }

    [Test]
    public void AddLattice_registers_the_evaluator_as_a_hosted_service_and_the_ledger_as_a_singleton()
    {
        var services = new ServiceCollection();
        var builder = Substitute.For<ISiloBuilder>();
        builder.Services.Returns(services);

        builder.AddLattice((_, _) => { });

        var evaluator = services.Single(d =>
            d.ServiceType == typeof(IHostedService) && d.ImplementationType == typeof(EstateLoadInputEvaluator));
        var ledger = services.Single(d => d.ServiceType == typeof(WalAcutePartitionLedger));
        Assert.Multiple(() =>
        {
            Assert.That(evaluator.Lifetime, Is.EqualTo(ServiceLifetime.Singleton));
            Assert.That(ledger.Lifetime, Is.EqualTo(ServiceLifetime.Singleton));
        });
    }

    [Test]
    public async Task The_sampler_and_the_evaluator_an_AddLattice_silo_builds_share_one_ledger()
    {
        var services = new ServiceCollection();
        var builder = Substitute.For<ISiloBuilder>();
        builder.Services.Returns(services);
        builder.AddLattice((_, _) => { });

        // Every registration AddLattice made, but of its hosted services only
        // these two, resolved through their own descriptors: a later factory
        // registration that dropped the ledger would fail here, not silently
        // disconnect the WAL saturation input.
        IServiceCollection silo = new ServiceCollection();
        foreach (var descriptor in services)
        {
            if (descriptor.ServiceType != typeof(IHostedService)
                || descriptor.ImplementationType == typeof(WalSaturationSampler)
                || descriptor.ImplementationType == typeof(EstateLoadInputEvaluator))
            {
                silo.Add(descriptor);
            }
        }

        silo.AddLogging();
        silo.AddSingleton(Substitute.For<IGrainFactory>());
        await using var provider = silo.BuildServiceProvider();

        var hosted = provider.GetServices<IHostedService>().ToArray();
        var ledger = provider.GetRequiredService<WalAcutePartitionLedger>();
        Assert.Multiple(() =>
        {
            Assert.That(hosted.OfType<WalSaturationSampler>().Single().AcutePartitions, Is.SameAs(ledger));
            Assert.That(hosted.OfType<EstateLoadInputEvaluator>().Single().WalSaturation, Is.SameAs(ledger));
        });
    }

    [Test]
    public void Members_reject_missing_arguments()
    {
        var input = new RecordingInput();
        var logger = NullLogger<EstateLoadInputEvaluator>.Instance;
        var time = new VirtualTimeProvider();
        Func<StoragePressureTally[]> tallies = () => [];

        Assert.That(() => new EstateLoadInputEvaluator(null!, input, null, null, logger, time, tallies), Throws.ArgumentNullException);
        Assert.That(() => new EstateLoadInputEvaluator(new LatticeOptions(), null!, null, null, logger, time, tallies), Throws.ArgumentNullException);
        Assert.That(() => new EstateLoadInputEvaluator(new LatticeOptions(), input, null, null, null!, time, tallies), Throws.ArgumentNullException);
        Assert.That(() => new EstateLoadInputEvaluator(new LatticeOptions(), input, null, null, logger, null!, tallies), Throws.ArgumentNullException);
        Assert.That(() => new EstateLoadInputEvaluator(new LatticeOptions(), input, null, null, logger, time, null!), Throws.ArgumentNullException);
    }

    /// <summary>
    /// A resolver that has read <see cref="Tree"/>'s placement pin, with
    /// partition <c>i</c> on a provider naming account <c>identities[i]</c>.
    /// </summary>
    private static async Task<StorageTargetResolver> PlacedResolverAsync(params string[] identities)
    {
        var catalog = Substitute.For<IWalStorageProviderCatalog>();
        var placements = new (int Partition, string ProviderKey)[identities.Length];
        for (var partition = 0; partition < identities.Length; partition++)
        {
            var key = "s3-provider-" + partition;
            var provider = Substitute.For<IWalStorageProvider, IStorageAccountIdentity>();
            ((IStorageAccountIdentity)provider).StorageAccountIdentity.Returns(identities[partition]);
            catalog.TryGet(key, out Arg.Any<IWalStorageProvider>()).Returns(ci => { ci[1] = provider; return true; });
            placements[partition] = (partition, key);
        }

        var registry = Substitute.For<ILatticeRegistry>();
        registry.GetWalPlacementAsync(Tree).Returns(Task.FromResult(WalPlacementPinFor(placements)));
        var factory = Substitute.For<IGrainFactory>();
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.Get(Arg.Any<string>()).Returns(new LatticeOptions());
        var optionsResolver = new LatticeOptionsResolver(factory, monitor, logger: null, walProviderCatalog: catalog);
        if (identities.Length > 0)
            await optionsResolver.GetWalPlacementSnapshotAsync(Tree);

        return new StorageTargetResolver(optionsResolver, new ServiceCollection().BuildServiceProvider());
    }

    private static WalPlacementPin WalPlacementPinFor((int Partition, string ProviderKey)[] placements) =>
        placements.Length == 0
            ? WalPlacementPin.Create()
            : WalPlacementPin.Create().WithPartitions(placements, newVersion: 1);

    /// <summary>Records every report the evaluator makes.</summary>
    private sealed class RecordingInput : IEstateLoadInput
    {
        public List<(StorageTargetKey Target, EstateLoadCause Cause, string? Evidence)> Trips { get; } = [];

        public List<StorageTargetKey> Cleans { get; } = [];

        public void ReportTrip(StorageTargetKey target, EstateLoadCause cause, string? evidence) =>
            Trips.Add((target, cause, evidence));

        public void ReportClean(StorageTargetKey target) => Cleans.Add(target);
    }
}
