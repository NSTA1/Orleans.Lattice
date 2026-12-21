using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice.Tests.BPlusTree.Grains;

/// <summary>
/// Epic #6907, item #6911: the sampler notes into the
/// <see cref="WalAcutePartitionLedger"/> each partition whose OWN acute counter
/// crossed its Saturated threshold, so estate load shedding can attribute it to
/// the one storage account that partition is placed on.
/// </summary>
public partial class WalSaturationSamplerTests
{
    private static WalSaturationSampler CreateLedgerSampler(
        LatticeOptions options, WalAcutePartitionLedger ledger, out WalSaturationSignal signal)
    {
        signal = new WalSaturationSignal();
        signal.ResetForTesting();
        options.WalSaturationRecoveryWindow = TimeSpan.Zero;
        var monitor = Substitute.For<IOptionsMonitor<LatticeOptions>>();
        monitor.Get(Arg.Any<string>()).Returns(options);
        return new WalSaturationSampler(
            signal,
            new WalSaturationObserverDispatcher([], NullLogger<WalSaturationObserverDispatcher>.Instance),
            monitor,
            NullLogger<WalSaturationSampler>.Instance,
            new InMemoryWalCursorRegistry(),
            ledger);
    }

    private static List<(string TreeId, int Partition, WalSaturationCause Cause)> Drain(WalAcutePartitionLedger ledger)
    {
        var drained = new List<(string TreeId, int Partition, WalSaturationCause Cause)>();
        ledger.Drain(drained);
        return drained;
    }

    [TestCase(WalSaturationCause.DispatchTimeouts)]
    [TestCase(WalSaturationCause.ProviderFailures)]
    public async Task SampleOnceAsync_notes_only_the_partition_whose_own_acute_counter_crossed(WalSaturationCause cause)
    {
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        var sampler = CreateLedgerSampler(new LatticeOptions
        {
            WalSaturationDispatchTimeoutThreshold = 1,
            WalSaturationProviderFailureRateThreshold = 1,
        }, ledger, out var signal);
        var counters = cause == WalSaturationCause.ProviderFailures
            ? WalCommitLogWriter._providerFailureCounts
            : WalCommitLogWriter._dispatchTimeoutCounts;
        try
        {
            for (var partition = 0; partition < 2; partition++)
            {
                SeedPartition(_treeId, partition, depth: 0, cap: 16);
                counters[(_treeId, partition)] = 0;
            }

            await sampler.SampleOnceAsync(CancellationToken.None);
            counters[(_treeId, 1)] = 1;
            await sampler.SampleOnceAsync(CancellationToken.None);

            Assert.Multiple(() =>
            {
                Assert.That(Drain(ledger), Is.EqualTo(new[] { (_treeId, 1, cause) }));
                Assert.That(((IWalPartitionSaturationSignal)signal).GetCurrentState(_treeId, 0), Is.EqualTo(WalSaturationState.Saturated),
                    "the published verdict lands the tree-wide cause on partition 0 too, which is why the ledger exists");
            });
        }
        finally
        {
            signal.ResetForTesting();
        }
    }

    [Test]
    public async Task SampleOnceAsync_notes_flush_latency_only_once_the_partitions_own_run_is_long_enough()
    {
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        var sampler = CreateLedgerSampler(new LatticeOptions
        {
            WalSaturationFlushLatencyThreshold = TimeSpan.FromMilliseconds(1),
            WalSaturationFlushLatencySampleWindows = 2,
        }, ledger, out var signal);
        var trips = WalCommitLogWriter._flushLatencyTripCounts;
        try
        {
            trips[(_treeId, 0)] = 0;
            trips[(_treeId, 1)] = 0;
            await sampler.SampleOnceAsync(CancellationToken.None);

            // Partition 0 trips on two consecutive ticks; partition 1 trips,
            // misses a tick, then trips again, so its run never reaches two.
            trips[(_treeId, 0)] = 1;
            trips[(_treeId, 1)] = 1;
            await sampler.SampleOnceAsync(CancellationToken.None);
            var afterOne = Drain(ledger);
            trips[(_treeId, 0)] = 2;
            await sampler.SampleOnceAsync(CancellationToken.None);
            var afterTwo = Drain(ledger);
            trips[(_treeId, 1)] = 2;
            await sampler.SampleOnceAsync(CancellationToken.None);
            var afterBrokenRun = Drain(ledger);

            Assert.Multiple(() =>
            {
                Assert.That(afterOne, Is.Empty, "one tripping tick is short of the two-window run");
                Assert.That(afterTwo, Is.EqualTo(new[] { (_treeId, 0, WalSaturationCause.FlushLatency) }));
                Assert.That(afterBrokenRun, Is.Empty, "a tick without a trip breaks the partition's run");
            });
        }
        finally
        {
            trips.TryRemove((_treeId, 0), out _);
            trips.TryRemove((_treeId, 1), out _);
            signal.ResetForTesting();
        }
    }

    [Test]
    public async Task SampleOnceAsync_drops_the_run_of_a_partition_that_stops_tripping()
    {
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        var sampler = CreateLedgerSampler(new LatticeOptions
        {
            WalSaturationFlushLatencyThreshold = TimeSpan.FromMilliseconds(1),
            WalSaturationFlushLatencySampleWindows = 3,
        }, ledger, out var signal);
        var trips = WalCommitLogWriter._flushLatencyTripCounts;
        try
        {
            trips[(_treeId, 0)] = 0;
            trips[(_treeId, 1)] = 0;
            await sampler.SampleOnceAsync(CancellationToken.None);
            trips[(_treeId, 0)] = 1;
            trips[(_treeId, 1)] = 1;
            await sampler.SampleOnceAsync(CancellationToken.None);
            var whileTripping = sampler.PartitionFlushLatencyRunCount;

            // Partition 0 stops tripping; partition 1's tree is gone altogether.
            trips.TryRemove((_treeId, 1), out _);
            await sampler.SampleOnceAsync(CancellationToken.None);

            Assert.Multiple(() =>
            {
                Assert.That(whileTripping, Is.EqualTo(2));
                Assert.That(sampler.PartitionFlushLatencyRunCount, Is.Zero, "no tick, no run: the map holds only partitions tripping now");
            });
        }
        finally
        {
            trips.TryRemove((_treeId, 0), out _);
            trips.TryRemove((_treeId, 1), out _);
            signal.ResetForTesting();
        }
    }

    [TestCase(WalSaturationCause.AdmissionDepth, WalSaturationState.Saturated)]
    [TestCase(WalSaturationCause.MaterialiserPinLatency, WalSaturationState.Throttled)]
    public async Task SampleOnceAsync_never_notes_admission_depth_or_pin_latency(WalSaturationCause cause, WalSaturationState reads)
    {
        var ledger = new WalAcutePartitionLedger();
        ledger.Enable();
        var sampler = CreateLedgerSampler(new LatticeOptions
        {
            WalSaturationAcuteOnly = false,
            WalSaturationMaterialiserPinLatencyThreshold = TimeSpan.FromMilliseconds(1),
            WalSaturationMaterialiserPinLatencySampleWindows = 1,
        }, ledger, out var signal);
        WalMaterialiserPinPressure.ResetForTests();
        try
        {
            SeedPartition(_treeId, 0, depth: 0, cap: 16);
            await sampler.SampleOnceAsync(CancellationToken.None);
            if (cause == WalSaturationCause.AdmissionDepth)
            {
                SeedPartition(_treeId, 0, depth: 16, cap: 16);
            }
            else
            {
                WalMaterialiserPinPressure.RecordWrite(
                    _treeId + WalMaterialiserPinRouting.ShardSeparator + "0",
                    elapsedMs: 30_000, faulted: false, latencyThresholdMs: 1);
            }

            await sampler.SampleOnceAsync(CancellationToken.None);

            Assert.Multiple(() =>
            {
                Assert.That(signal.GetCurrentState(_treeId), Is.EqualTo(reads), "the input was real");
                Assert.That(Drain(ledger), Is.Empty);
            });
        }
        finally
        {
            WalMaterialiserPinPressure.ResetForTests();
            signal.ResetForTesting();
        }
    }

    [Test]
    public async Task SampleOnceAsync_notes_nothing_until_the_ledger_is_enabled()
    {
        var ledger = new WalAcutePartitionLedger();
        var sampler = CreateLedgerSampler(new LatticeOptions { WalSaturationDispatchTimeoutThreshold = 1 }, ledger, out var signal);
        try
        {
            WalCommitLogWriter._dispatchTimeoutCounts[(_treeId, 0)] = 0;
            await sampler.SampleOnceAsync(CancellationToken.None);
            WalCommitLogWriter._dispatchTimeoutCounts[(_treeId, 0)] = 1;

            await sampler.SampleOnceAsync(CancellationToken.None);

            Assert.Multiple(() =>
            {
                Assert.That(signal.GetCurrentState(_treeId), Is.EqualTo(WalSaturationState.Saturated));
                Assert.That(Drain(ledger), Is.Empty);
            });
        }
        finally
        {
            signal.ResetForTesting();
        }
    }
}
