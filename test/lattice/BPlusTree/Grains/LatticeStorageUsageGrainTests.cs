using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;
using Orleans.Runtime;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Unit tests for <see cref="LatticeStorageUsageGrain"/>, the per-tree
/// byte-accurate storage-usage aggregator. Pins the reliability contract from
/// issue #1728: a storage surface that fails to answer must flag the report
/// <see cref="TreeStorageUsageReport.Partial"/> rather than contribute a
/// silent zero that understates the tree while still presenting the total as
/// authoritative. Also pins the bounded fan-out that keeps a wide tree from
/// dispatching every shard-root read in one burst.
/// </summary>
[TestFixture]
public sealed partial class LatticeStorageUsageGrainTests
{
    private const string TreeId = "usage-test-tree";

    private readonly List<IDisposable> _disposables = [];

    [TearDown]
    public void DisposeMeters()
    {
        foreach (var d in _disposables)
        {
            d.Dispose();
        }
        _disposables.Clear();
    }

    /// <summary>
    /// Builds the grain over substituted shard roots and WAL shards. The
    /// per-shard and per-partition behaviours are supplied as delegates so a
    /// test can fail one surface, block one surface, or count concurrency.
    /// </summary>
    private LatticeStorageUsageGrain CreateGrain(
        int shardCount,
        int walPartitions,
        Func<int, Task<ShardStorageUsage>> shardBehaviour,
        Func<int, Task<long>> walBehaviour,
        LatticeOptions? options = null,
        string? treeId = null,
        Func<int, Task<long>>? walPhysicalBehaviour = null,
        TimeProvider? timeProvider = null,
        IServiceProvider? activationServices = null)
    {
        var tree = treeId ?? TreeId;
        var context = Substitute.For<IGrainContext>();
        context.GrainId.Returns(GrainId.Create("ol.lsu", tree));
        if (activationServices is not null)
        {
            context.ActivationServices.Returns(activationServices);
        }

        var factory = Substitute.For<IGrainFactory>();
        options ??= new LatticeOptions();
        options.WalPartitions = walPartitions;
        var registry = Substitute.For<ILatticeRegistry>();
        factory.GetGrain<ILatticeRegistry>(LatticeConstants.RegistryTreeId).Returns(registry);
        registry.GetEntryAsync(tree).Returns(new Orleans.Lattice.BPlusTree.State.TreeRegistryEntry
        {
            MaxLeafKeys = 128, MaxInternalChildren = 128, ShardCount = shardCount,
            WalPartitions = walPartitions,
            ShardMap = ShardMap.CreateDefault(Math.Max(16, shardCount), shardCount),
        });

        var lattice = Substitute.For<ILattice>();
        var map = ShardMap.CreateDefault(Math.Max(16, shardCount), shardCount);
        lattice.GetRoutingAsync(true, Arg.Any<CancellationToken>()).Returns(new RoutingInfo(tree, map));
        factory.GetGrain<ILattice>(tree).Returns(lattice);

        for (var i = 0; i < shardCount; i++)
        {
            var idx = i;
            var shard = Substitute.For<IShardRootGrain>();
            shard.GetStorageUsageAsync(Arg.Any<CancellationToken>()).Returns(_ => shardBehaviour(idx));
            shard.RefreshLeafByteFootprintsAsync(Arg.Any<CancellationToken>()).Returns(_ => shardBehaviour(idx));
            factory.GetGrain<IShardRootGrain>($"{tree}/{idx}").Returns(shard);
        }

        for (var p = 0; p < walPartitions; p++)
        {
            var partition = p;
            var wal = Substitute.For<IWalShardGrain>();
            // Physical size defaults to mirroring retained, which is the
            // shape of a backend holding no dead bytes. A test that needs
            // the two to diverge - the whole point of the split - passes
            // walPhysicalBehaviour explicitly.
            wal.GetByteSizesAsync(Arg.Any<CancellationToken>()).Returns(async _ =>
            {
                var physical = await (walPhysicalBehaviour ?? walBehaviour)(partition);
                var retained = await walBehaviour(partition);
                return (retained, physical);
            });
            factory.GetGrain<IWalShardGrain>($"{tree}/{partition}").Returns(wal);
        }

        var usageMetrics = new LatticeStorageUsageMetrics();
        var admissionMetrics = new LatticeAdmissionMetrics();
        _disposables.Add(usageMetrics);
        _disposables.Add(admissionMetrics);

        return new LatticeStorageUsageGrain(
            context,
            factory,
            TestOptionsResolver.ForFactory(factory, options),
            usageMetrics,
            admissionMetrics,
            NullLogger<LatticeStorageUsageGrain>.Instance,
            timeProvider);
    }

    private static Task<ShardStorageUsage> Usage(long leaf, long snapshot, long liveKeys) =>
        Task.FromResult(new ShardStorageUsage
        {
            LeafStateBytes = leaf,
            SnapshotBytes = snapshot,
            LiveKeys = liveKeys,
        });

    /// <summary>
    /// Scrapes one observable gauge for one tree, returning <c>null</c> when the
    /// gauge reported no measurement at all for it. The null/value distinction
    /// is the whole point: it is what separates "never measured" from
    /// "measured and zero" (issue #2693).
    /// </summary>
    private static long? ReadGauge(string instrument, string tree)
    {
        long? found = null;
        using var listener = new MeterListener
        {
            InstrumentPublished = (inst, l) =>
            {
                if (ReferenceEquals(inst.Meter, LatticeMetrics.Meter) && inst.Name == instrument)
                {
                    l.EnableMeasurementEvents(inst);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            foreach (var t in tags)
            {
                if (t.Key == LatticeMetrics.TagTree && (string?)t.Value == tree)
                {
                    found = value;
                }
            }
        });
        listener.Start();
        listener.RecordObservableInstruments();
        return found;
    }

    // --- Issue #2693: the gauges must agree with real stored state ---

    /// <summary>
    /// End-to-end ground truth for issue #2693, across the real aggregation
    /// pipeline rather than against the metrics sink in isolation: the shard
    /// roots hold a known-nonzero footprint, the grain assembles and publishes
    /// the report, and the gauges must read back exactly that footprint. This
    /// is the assertion that would have contradicted the retracted #2692
    /// diagnosis, which read a zero off these gauges while 137 MB of
    /// leaf-snapshot state existed on disk.
    /// </summary>
    [Test]
    public async Task GetReportAsync_publishes_the_real_shard_footprint_to_the_byte_gauges()
    {
        var tree = $"usage-e2e-{Guid.NewGuid():N}";
        var grain = CreateGrain(
            shardCount: 2,
            walPartitions: 1,
            shardBehaviour: _ => Usage(leaf: 1_000, snapshot: 137_000, liveKeys: 9),
            walBehaviour: _ => Task.FromResult(500L),
            treeId: tree,
            walPhysicalBehaviour: _ => Task.FromResult(800L));

        await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(ReadGauge(LatticeMetrics.StorageLeafStateBytesName, tree), Is.EqualTo(2_000),
                "the leaf-state gauge must report the summed shard footprint, not a zero");
            Assert.That(ReadGauge(LatticeMetrics.StorageSnapshotBytesName, tree), Is.EqualTo(274_000),
                "the snapshot gauge must report the summed shard footprint, not a zero");
            Assert.That(ReadGauge(LatticeMetrics.StorageWalPhysicalBytesName, tree), Is.EqualTo(800));
            Assert.That(ReadGauge(LatticeMetrics.StorageWalBytesName, tree), Is.EqualTo(500));
            Assert.That(ReadGauge(LatticeMetrics.StorageTotalBytesName, tree), Is.EqualTo(276_800));
            Assert.That(ReadGauge(LatticeMetrics.StorageUsageDeepPublishedName, tree), Is.EqualTo(1),
                "a report assembled from the shard roots is a deep measurement");
        });
    }

    /// <summary>
    /// The same pipeline with a genuinely empty tree: every gauge must export
    /// an explicit zero, and the depth gauge must read 1. Paired with
    /// <see cref="GetReportAsync_publishes_the_real_shard_footprint_to_the_byte_gauges"/>
    /// this pins both directions of the discrimination - a measured zero is
    /// reported as a zero, and (in
    /// <c>LatticeStorageUsageMetricsTests</c>) an unmeasured surface is
    /// reported as nothing at all.
    /// </summary>
    [Test]
    public async Task GetReportAsync_publishes_an_explicit_zero_for_a_genuinely_empty_tree()
    {
        var tree = $"usage-e2e-{Guid.NewGuid():N}";
        var grain = CreateGrain(
            shardCount: 2,
            walPartitions: 1,
            shardBehaviour: _ => Usage(leaf: 0, snapshot: 0, liveKeys: 0),
            walBehaviour: _ => Task.FromResult(0L),
            treeId: tree);

        await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(ReadGauge(LatticeMetrics.StorageLeafStateBytesName, tree), Is.EqualTo(0));
            Assert.That(ReadGauge(LatticeMetrics.StorageSnapshotBytesName, tree), Is.EqualTo(0));
            Assert.That(ReadGauge(LatticeMetrics.StorageWalPhysicalBytesName, tree), Is.EqualTo(0));
            Assert.That(ReadGauge(LatticeMetrics.StorageUsageDeepPublishedName, tree), Is.EqualTo(1),
                "an empty tree was still measured, so the depth gauge must say so");
        });
    }

    // --- Problem 1: a failed shard must not silently understate the tree ---

    [Test]
    public async Task GetReportAsync_shard_fanout_failure_marks_the_report_partial()
    {
        var grain = CreateGrain(
            shardCount: 2,
            walPartitions: 1,
            shardBehaviour: i => i == 0
                ? Task.FromException<ShardStorageUsage>(new InvalidOperationException("shard 0 down"))
                : Usage(leaf: 100, snapshot: 10, liveKeys: 5),
            walBehaviour: _ => Task.FromResult(7L));

        var report = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            // The headline guard. Before the fix the failed shard contributed a
            // zeroed ShardStorageUsage and Partial stayed false, so a caller saw
            // an understated total presented as complete.
            Assert.That(report.Partial, Is.True, "A shard that did not answer must flag the report Partial.");
            // The surviving shard still contributes: one bad shard does not
            // abort the whole tree.
            Assert.That(report.LeafStateBytes, Is.EqualTo(100));
            Assert.That(report.SnapshotBytes, Is.EqualTo(10));
            Assert.That(report.LiveKeys, Is.EqualTo(5));
            Assert.That(report.WalRetainedBytes, Is.EqualTo(7));
        });
    }

    [Test]
    public async Task GetReportAsync_every_shard_failing_reports_partial_rather_than_a_confident_zero()
    {
        var grain = CreateGrain(
            shardCount: 3,
            walPartitions: 1,
            shardBehaviour: _ => Task.FromException<ShardStorageUsage>(new TimeoutException("deadline")),
            walBehaviour: _ => Task.FromResult(0L));

        var report = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report.Partial, Is.True);
            Assert.That(report.LeafStateBytes, Is.Zero);
            Assert.That(report.TotalBytes, Is.Zero);
        });
    }

    [Test]
    public async Task GetReportAsync_all_shards_healthy_is_not_partial()
    {
        var grain = CreateGrain(
            shardCount: 3,
            walPartitions: 2,
            shardBehaviour: _ => Usage(leaf: 100, snapshot: 10, liveKeys: 5),
            walBehaviour: _ => Task.FromResult(7L));

        var report = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report.Partial, Is.False);
            Assert.That(report.LeafStateBytes, Is.EqualTo(300));
            Assert.That(report.SnapshotBytes, Is.EqualTo(30));
            Assert.That(report.LiveKeys, Is.EqualTo(15));
            Assert.That(report.WalRetainedBytes, Is.EqualTo(14));
            Assert.That(report.TotalBytes, Is.EqualTo(344));
        });
    }

    [Test]
    public async Task GetReportAsync_totals_physical_bytes_not_live_payload()
    {
        // The defect issue #3107 measured: a log-structured WAL reclaims
        // space only by rewriting the file, so payload that has been trimmed
        // but not yet compacted is real occupancy the retained figure does
        // not count. Here each of the two partitions holds 7 live bytes
        // inside a 50-byte file, the ~7x gap a real shard reaches as dead
        // bytes accumulate. The report must carry both, and the total - the
        // number a capacity decision is made on - must be the physical one.
        var grain = CreateGrain(
            shardCount: 3,
            walPartitions: 2,
            shardBehaviour: _ => Usage(leaf: 100, snapshot: 10, liveKeys: 5),
            walBehaviour: _ => Task.FromResult(7L),
            walPhysicalBehaviour: _ => Task.FromResult(50L));

        var report = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report.Partial, Is.False);
            Assert.That(report.WalRetainedBytes, Is.EqualTo(14), "live payload across both partitions");
            Assert.That(report.WalPhysicalBytes, Is.EqualTo(100), "actual file footprint across both partitions");
            Assert.That(
                report.TotalBytes,
                Is.EqualTo(430),
                "330 of shard state plus the 100 physical WAL bytes; totalling the 14 retained bytes instead understates the tree by the dead space, which is the whole defect");
        });
    }

    [Test]
    public async Task GetReportAsync_a_shard_reporting_genuine_zeroes_is_not_partial()
    {
        // An empty shard answers with zeroes, which must stay distinguishable
        // from a shard that did not answer at all.
        var grain = CreateGrain(
            shardCount: 2,
            walPartitions: 1,
            shardBehaviour: i => i == 0 ? Usage(0, 0, 0) : Usage(leaf: 50, snapshot: 5, liveKeys: 2),
            walBehaviour: _ => Task.FromResult(1L));

        var report = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report.Partial, Is.False);
            Assert.That(report.LeafStateBytes, Is.EqualTo(50));
        });
    }

    // --- The WAL -1 sentinel keeps its existing meaning ---

    [Test]
    public async Task GetReportAsync_wal_negative_sentinel_marks_partial_and_contributes_nothing()
    {
        var grain = CreateGrain(
            shardCount: 1,
            walPartitions: 2,
            shardBehaviour: _ => Usage(leaf: 100, snapshot: 0, liveKeys: 1),
            // Partition 0 reports "byte accounting unsupported"; partition 1 answers.
            walBehaviour: p => Task.FromResult(p == 0 ? -1L : 9L));

        var report = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report.Partial, Is.True);
            Assert.That(report.WalRetainedBytes, Is.EqualTo(9), "The -1 sentinel contributes nothing, not -1.");
            Assert.That(report.TotalBytes, Is.EqualTo(109));
        });
    }

    [Test]
    public async Task GetReportAsync_wal_fanout_failure_marks_partial()
    {
        var grain = CreateGrain(
            shardCount: 1,
            walPartitions: 1,
            shardBehaviour: _ => Usage(leaf: 100, snapshot: 0, liveKeys: 1),
            walBehaviour: _ => Task.FromException<long>(new InvalidOperationException("wal down")));

        var report = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report.Partial, Is.True);
            Assert.That(report.WalRetainedBytes, Is.Zero);
            Assert.That(report.LeafStateBytes, Is.EqualTo(100));
        });
    }

    // --- Problem 2: the per-tree surface fan-out is bounded ---

    [Test]
    public async Task GetReportAsync_surface_fanout_never_exceeds_the_configured_bound()
    {
        const int Bound = 3;
        const int Shards = 8;
        const int Partitions = 4;

        var inFlight = 0;
        var peak = 0;
        // Released only once the gate is provably saturated, so the test proves
        // overlap without depending on any timing.
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task TrackAsync()
        {
            var current = Interlocked.Increment(ref inFlight);
            RecordPeak(ref peak, current);
            if (current >= Bound) release.TrySetResult();
            await release.Task;
            Interlocked.Decrement(ref inFlight);
        }

        var grain = CreateGrain(
            shardCount: Shards,
            walPartitions: Partitions,
            shardBehaviour: async _ =>
            {
                await TrackAsync();
                return new ShardStorageUsage { LeafStateBytes = 1 };
            },
            walBehaviour: async _ =>
            {
                await TrackAsync();
                return 1L;
            },
            options: new LatticeOptions { MaxConcurrentStorageUsageSurfaces = Bound });

        var report = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            // The bound is a joint ceiling over shard roots and WAL partitions.
            Assert.That(peak, Is.EqualTo(Bound),
                $"Expected at most {Bound} concurrent surface reads across {Shards} shards and {Partitions} WAL partitions.");
            // ...and the bound changed only the schedule, not the answer.
            Assert.That(report.LeafStateBytes, Is.EqualTo(Shards));
            Assert.That(report.WalRetainedBytes, Is.EqualTo(Partitions));
            Assert.That(report.Partial, Is.False);
        });
    }

    [Test]
    public async Task GetReportAsync_bound_wider_than_the_tree_still_produces_the_same_report()
    {
        var grain = CreateGrain(
            shardCount: 2,
            walPartitions: 1,
            shardBehaviour: _ => Usage(leaf: 10, snapshot: 1, liveKeys: 1),
            walBehaviour: _ => Task.FromResult(3L),
            options: new LatticeOptions { MaxConcurrentStorageUsageSurfaces = 1024 });

        var report = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.That(report.TotalBytes, Is.EqualTo(25));
    }

    [Test]
    public async Task GetReportAsync_bound_below_one_is_clamped_and_does_not_deadlock()
    {
        var grain = CreateGrain(
            shardCount: 3,
            walPartitions: 2,
            shardBehaviour: _ => Usage(leaf: 10, snapshot: 0, liveKeys: 1),
            walBehaviour: _ => Task.FromResult(2L),
            options: new LatticeOptions { MaxConcurrentStorageUsageSurfaces = 0 });

        var report = await grain.GetReportAsync(forceRefresh: false, CancellationToken.None);

        Assert.Multiple(() =>
        {
            Assert.That(report.LeafStateBytes, Is.EqualTo(30));
            Assert.That(report.WalRetainedBytes, Is.EqualTo(4));
        });
    }

    // --- Problem 3: cancellation is prompt and leaves nothing unobserved ---

    [Test]
    public void GetReportAsync_cancelled_mid_fanout_throws_rather_than_returning_a_misleading_total()
    {
        using var cts = new CancellationTokenSource();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var grain = CreateGrain(
            shardCount: 8,
            walPartitions: 2,
            shardBehaviour: async _ =>
            {
                started.TrySetResult();
                await Task.Delay(Timeout.Infinite, cts.Token);
                return new ShardStorageUsage();
            },
            walBehaviour: async _ =>
            {
                started.TrySetResult();
                await Task.Delay(Timeout.Infinite, cts.Token);
                return 0L;
            },
            options: new LatticeOptions { MaxConcurrentStorageUsageSurfaces = 2 });

        var pending = grain.GetReportAsync(forceRefresh: false, cts.Token);

        Assert.That(async () =>
        {
            await started.Task;
            await cts.CancelAsync();
            await pending;
        }, Throws.InstanceOf<OperationCanceledException>());
    }

    /// <summary>
    /// Sentinel fault thrown only by this test's fake surfaces. The
    /// <see cref="TaskScheduler.UnobservedTaskException"/> hook is process-global,
    /// so in a full-suite run it also catches faults abandoned by fixtures running
    /// in parallel; matching on this type scopes the assertion to the claim the
    /// test can actually own - that <b>this</b> fan-out observed <b>its own</b>
    /// children.
    /// </summary>
    private sealed class SurfaceProbeException(string message) : Exception(message);

    [Test]
    public async Task GetReportAsync_cancelled_fanout_leaves_no_unobserved_task_exceptions()
    {
        var unobserved = new List<Exception>();
        void Handler(object? sender, UnobservedTaskExceptionEventArgs e)
        {
            if (e.Exception.Flatten().InnerExceptions.Any(x => x is SurfaceProbeException))
            {
                lock (unobserved) unobserved.Add(e.Exception);
            }

            e.SetObserved();
        }

        TaskScheduler.UnobservedTaskException += Handler;
        try
        {
            using var cts = new CancellationTokenSource();
            var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var grain = CreateGrain(
                shardCount: 16,
                walPartitions: 4,
                // Half the shards fail outright while the fan-out is being
                // cancelled: the old shape awaited the shard batch and the WAL
                // batch in sequence, so a throw from the first left the second
                // batch's tasks abandoned.
                shardBehaviour: async i =>
                {
                    started.TrySetResult();
                    await Task.Delay(20, CancellationToken.None);
                    if (i % 2 == 0) throw new SurfaceProbeException($"shard {i} down");
                    return new ShardStorageUsage { LeafStateBytes = 1 };
                },
                walBehaviour: async _ =>
                {
                    await Task.Delay(20, CancellationToken.None);
                    throw new SurfaceProbeException("wal down");
                },
                options: new LatticeOptions { MaxConcurrentStorageUsageSurfaces = 4 });

            var pending = grain.GetReportAsync(forceRefresh: false, cts.Token);
            await started.Task;
            await cts.CancelAsync();
            try
            {
                await pending;
            }
            catch (OperationCanceledException)
            {
                // Expected when cancellation wins the race.
            }

            // Force finalisation of any task dropped without its fault observed.
            for (var i = 0; i < 3; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }

            lock (unobserved)
            {
                Assert.That(unobserved, Is.Empty, "The bounded fan-out must observe every child fault.");
            }
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= Handler;
        }
    }

    private static void RecordPeak(ref int peak, int candidate)
    {
        var observed = Volatile.Read(ref peak);
        while (candidate > observed)
        {
            var prior = Interlocked.CompareExchange(ref peak, candidate, observed);
            if (prior == observed) return;
            observed = prior;
        }
    }
}
