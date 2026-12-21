using System.Diagnostics;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Tests.Fakes;

namespace Orleans.Lattice.Tests.Storage;

/// <summary>
/// Tests for <see cref="StoragePressureRecorder"/> and
/// <see cref="StoragePressureTally"/> (epic #6907, item #6909): what each class
/// of storage call records against its target, that recording allocates
/// nothing, and that the process-wide aggregate the replay governor reads is
/// exactly what it was before the recorder went per target.
/// </summary>
[TestFixture]
public sealed class StoragePressureRecorderTests
{
    private static readonly long Fast = Stopwatch.Frequency / 1000;

    private static long Stall => StoragePressureRecorder.StallThresholdTicks;

    /// <summary>A target no other test records against.</summary>
    private static StorageTargetKey UniqueTarget() =>
        StorageTargetKey.ForWalProvider("s1-recorder-" + Guid.NewGuid().ToString("N"));

    private static StoragePressureTally UniqueTally() => StoragePressureRecorder.For(UniqueTarget())!;

    [Test]
    public void Record_keeps_calls_stalls_and_failures_apart_per_kind()
    {
        var tally = UniqueTally();

        tally.Record(StorageCallKind.Request, Fast, failed: false);
        tally.Record(StorageCallKind.Request, Stall, failed: false);
        tally.Record(StorageCallKind.Request, Fast, failed: true);
        tally.Record(StorageCallKind.Foreground, Stall + 1, failed: true);
        tally.Record(StorageCallKind.Background, Stall - 1, failed: false);

        var sample = tally.Read();
        Assert.Multiple(() =>
        {
            Assert.That(sample.Requests, Is.EqualTo(3));
            Assert.That(sample.Stalls(StorageCallKind.Request), Is.EqualTo(1), "a call AT the threshold is a stall");
            Assert.That(sample.Failures(StorageCallKind.Request), Is.EqualTo(1));
            Assert.That(sample.Calls(StorageCallKind.Foreground), Is.EqualTo(1));
            Assert.That(sample.Stalls(StorageCallKind.Foreground), Is.EqualTo(1));
            Assert.That(sample.Failures(StorageCallKind.Foreground), Is.EqualTo(1));
            Assert.That(sample.Calls(StorageCallKind.Background), Is.EqualTo(1));
            Assert.That(sample.Stalls(StorageCallKind.Background), Is.Zero, "a call just under the threshold is not");
            Assert.That(sample.Failures(StorageCallKind.Background), Is.Zero);
            Assert.That(sample.TotalStalls, Is.EqualTo(2));
            Assert.That(sample.Target, Is.EqualTo(tally.Target));
        });
    }

    [Test]
    public void Only_successful_foreground_calls_are_bucketed_by_latency()
    {
        var tally = UniqueTally();
        var start = tally.Read();

        for (var i = 0; i < 99; i++)
        {
            tally.Record(StorageCallKind.Foreground, Stopwatch.Frequency * 4 / 1000, failed: false);
        }

        tally.Record(StorageCallKind.Foreground, Stopwatch.Frequency * 3, failed: false);
        tally.Record(StorageCallKind.Foreground, Stopwatch.Frequency * 60, failed: true);
        tally.Record(StorageCallKind.Request, Stopwatch.Frequency * 60, failed: false);
        tally.Record(StorageCallKind.Background, Stopwatch.Frequency * 60, failed: false);

        var end = tally.Read();
        Assert.Multiple(() =>
        {
            Assert.That(end.ForegroundLatencySamples, Is.EqualTo(100));
            Assert.That(end.ForegroundP99MillisecondsSince(start), Is.EqualTo(4.096).Within(1e-9),
                "99 of the 100 successful reads took 4 ms, in the [3.584, 4.096) ms bucket");
            Assert.That(end.ForegroundP99MillisecondsSince(end), Is.Null, "no call completed in an empty window");
            Assert.That(default(StoragePressureSample).ForegroundP99MillisecondsSince(start), Is.Null);
        });
    }

    [TestCase(408, true)]
    [TestCase(429, true)]
    [TestCase(500, true)]
    [TestCase(502, true)]
    [TestCase(503, true)]
    [TestCase(504, true)]
    [TestCase(0, false)]
    [TestCase(404, false)]
    [TestCase(409, false)]
    [TestCase(412, false)]
    public void NoteRetry_counts_only_throttling_and_unavailability(int status, bool counts)
    {
        var tally = UniqueTally();

        tally.NoteRetry(status);

        Assert.That(tally.Read().ThrottleRetries, Is.EqualTo(counts ? 1 : 0));
    }

    [Test]
    [NonParallelizable]
    public void A_call_is_judged_by_the_injected_stall_threshold()
    {
        try
        {
            StoragePressureRecorder.ConfigureStallThreshold(TimeSpan.FromSeconds(2));
            var tally = UniqueTally();

            tally.Record(StorageCallKind.Background, Stopwatch.Frequency * 3, failed: false);
            tally.Record(StorageCallKind.Background, Stopwatch.Frequency, failed: false);

            Assert.Multiple(() =>
            {
                Assert.That(StoragePressureRecorder.StallThreshold, Is.EqualTo(TimeSpan.FromSeconds(2)).Within(TimeSpan.FromTicks(1)));
                Assert.That(tally.Read().Stalls(StorageCallKind.Background), Is.EqualTo(1));
            });
        }
        finally
        {
            StoragePressureRecorder.ResetStallThresholdForTest();
        }

        Assert.That(StoragePressureRecorder.StallThreshold, Is.EqualTo(StoragePressureRecorder.DefaultStallThreshold).Within(TimeSpan.FromTicks(1)));
    }

    [Test]
    public void The_stall_threshold_must_be_positive_and_defaults_to_ten_seconds()
    {
        Assert.Multiple(() =>
        {
            Assert.That(StoragePressureRecorder.DefaultStallThreshold, Is.EqualTo(TimeSpan.FromSeconds(10)));
            Assert.That(() => StoragePressureRecorder.ConfigureStallThreshold(TimeSpan.Zero), Throws.InstanceOf<ArgumentOutOfRangeException>());
            Assert.That(() => StoragePressureRecorder.ConfigureStallThreshold(TimeSpan.FromSeconds(-1)), Throws.InstanceOf<ArgumentOutOfRangeException>());
        });
    }

    [Test]
    public void For_returns_one_tally_per_target_and_none_for_the_empty_key()
    {
        var target = UniqueTarget();
        var same = StorageTargetKey.ForWalProvider(target.Value!["wal:".Length..]);

        var tally = StoragePressureRecorder.For(target);

        Assert.Multiple(() =>
        {
            Assert.That(tally, Is.Not.Null);
            Assert.That(StoragePressureRecorder.For(same), Is.SameAs(tally));
            Assert.That(StoragePressureRecorder.For(UniqueTarget()), Is.Not.SameAs(tally));
            Assert.That(StoragePressureRecorder.For(default), Is.Null);
            Assert.That(() => new StoragePressureTally(default), Throws.ArgumentException);
            Assert.That(StoragePressureRecorder.ReadAll().Select(s => s.Target), Does.Contain(target));
        });
    }

    [Test]
    public void An_unknown_call_kind_is_refused()
    {
        Assert.That(() => UniqueTally().Record((StorageCallKind)7, Fast, failed: false), Throws.InstanceOf<ArgumentOutOfRangeException>());
    }

    [Test]
    public void Registered_lists_each_target_once_and_only_ever_grows_at_its_end()
    {
        var first = UniqueTally();
        var before = StoragePressureRecorder.Registered;

        var second = UniqueTally();
        _ = StoragePressureRecorder.For(second.Target);
        var after = StoragePressureRecorder.Registered;

        Assert.Multiple(() =>
        {
            Assert.That(before, Does.Contain(first));
            Assert.That(after.Take(before.Length), Is.EqualTo(before), "every tally keeps its index");
            Assert.That(after.Count(t => ReferenceEquals(t, second)), Is.EqualTo(1));
            Assert.That(Array.IndexOf(after, second), Is.GreaterThan(Array.IndexOf(after, first)));
        });
    }

    [Test]
    public void ReadCounters_reads_the_window_counters_and_differences_two_readings()
    {
        var tally = UniqueTally();
        tally.Record(StorageCallKind.Request, Fast, failed: true);
        var earlier = tally.ReadCounters();

        tally.Record(StorageCallKind.Request, Stall, failed: false);
        tally.Record(StorageCallKind.Request, Fast, failed: false);
        tally.Record(StorageCallKind.Foreground, Stall, failed: true);
        tally.Record(StorageCallKind.Background, Fast, failed: true);
        tally.Record(StorageCallKind.Background, Stall, failed: false);
        tally.NoteRetry(503);
        tally.NoteRetry(409);

        Assert.Multiple(() =>
        {
            Assert.That(earlier, Is.EqualTo(new StoragePressureCounters(Requests: 1, ThrottleRetries: 0, Stalls: 0, BackgroundFailures: 0)));
            Assert.That(tally.ReadCounters().Since(earlier), Is.EqualTo(
                new StoragePressureCounters(Requests: 2, ThrottleRetries: 1, Stalls: 3, BackgroundFailures: 1)));
        });
    }

    [Test]
    public void Reading_the_registered_tallies_and_their_counters_allocates_nothing()
    {
        var tally = UniqueTally();
        tally.Record(StorageCallKind.Background, Stall, failed: true);

        var growth = AllocationProbe.Growth(
            _ => tally,
            (probe, iterations) =>
            {
                for (var i = 0; i < iterations; i++)
                {
                    AllocationProbe.ScalarSink += StoragePressureRecorder.Registered.Length + probe.ReadCounters().BackgroundFailures;
                }
            },
            smallSize: 1_000,
            largeSize: 10_000);

        Assert.That(growth, Is.Zero);
    }

    [Test]
    public void The_default_sample_reads_zero()
    {
        var sample = default(StoragePressureSample);

        Assert.Multiple(() =>
        {
            Assert.That(sample.Requests, Is.Zero);
            Assert.That(sample.TotalStalls, Is.Zero);
            Assert.That(sample.Failures(StorageCallKind.Background), Is.Zero);
            Assert.That(sample.ForegroundLatencyBuckets.Length, Is.Zero);
        });
    }

    [Test]
    [NonParallelizable]
    public void Recording_allocates_nothing()
    {
        var target = UniqueTarget();
        var tally = StoragePressureRecorder.For(target)!;
        try
        {
            var growth = AllocationProbe.Growth(
                _ => tally,
                (probe, iterations) =>
                {
                    for (var i = 0; i < iterations; i++)
                    {
                        probe.Record(StorageCallKind.Request, i, failed: (i & 7) == 0);
                        probe.Record(StorageCallKind.Foreground, i * Fast, failed: false);
                        probe.RecordSince(StorageCallKind.Background, Stopwatch.GetTimestamp(), failed: false);
                        probe.NoteRetry(429);
                        StoragePressureRecorder.RecordSliceRead(probe, i);
                        StoragePressureRecorder.NoteStorageRetry(probe, 503);
                        StoragePressureRecorder.RecordSliceRead(null, i);
                        AllocationProbe.ScalarSink += StoragePressureRecorder.For(target) is null ? 0 : 1;
                    }
                },
                smallSize: 1_000,
                largeSize: 10_000);

            Assert.That(growth, Is.Zero);
        }
        finally
        {
            ReplayStoragePressure.ResetForTest();
        }
    }

    [Test]
    [NonParallelizable]
    public void The_process_wide_aggregate_equals_the_pre_change_tallies()
    {
        // The replay governor (#5877) reads ReplayStoragePressure. Every seam now
        // records through StoragePressureRecorder, so drive a mixed workload
        // through it - slice reads and retries with and without a target, and
        // every per-target-only call - and compare the aggregate with the
        // pre-change tallies computed independently: one read per slice read,
        // one retry per 408/429/5xx retry, each read in BucketOf's bucket.
        var a = UniqueTally();
        var b = UniqueTally();
        var unrelated = UniqueTally();
        var targets = new[] { a, b, null };
        int[] statuses = [0, 200, 404, 408, 409, 412, 429, 500, 502, 503, 504];
        var expectedReads = 0L;
        var expectedTargetedReads = 0L;
        var expectedRetries = 0L;
        var expectedBuckets = new long[ReplayStoragePressure.LatencyBuckets];
        var random = new Random(6909);

        ReplayStoragePressure.ResetForTest();
        try
        {
            // The same workload through the pre-change entry points the seams
            // called directly, for a literal before/after comparison.
            var replay = new Random(6909);
            for (var i = 0; i < 5_000; i++)
            {
                ReplayStoragePressure.RecordSliceRead((long)(Math.Pow(2, replay.NextDouble() * 40) - 1));
                ReplayStoragePressure.NoteStorageRetry(statuses[replay.Next(statuses.Length)]);
            }

            var before = ReplayStoragePressure.Read();
            ReplayStoragePressure.ResetForTest();

            for (var i = 0; i < 5_000; i++)
            {
                var target = targets[i % targets.Length];
                var elapsed = (long)(Math.Pow(2, random.NextDouble() * 40) - 1);
                StoragePressureRecorder.RecordSliceRead(target, elapsed);
                expectedReads++;
                expectedTargetedReads += target is null ? 0 : 1;
                expectedBuckets[ReplayStoragePressure.BucketOf(elapsed)]++;

                var status = statuses[random.Next(statuses.Length)];
                StoragePressureRecorder.NoteStorageRetry(target, status);
                if (status is 408 or 429 or 500 or 502 or 503 or 504)
                {
                    expectedRetries++;
                }

                // Calls the aggregate never counted must still not reach it.
                unrelated.Record(StorageCallKind.Request, elapsed, failed: false);
                unrelated.Record(StorageCallKind.Background, elapsed, failed: true);
                unrelated.Record(StorageCallKind.Foreground, elapsed, failed: false);
                unrelated.NoteRetry(503);
            }

            var aggregate = ReplayStoragePressure.Read();
            Assert.Multiple(() =>
            {
                Assert.That(aggregate.SliceReads, Is.EqualTo(before.SliceReads));
                Assert.That(aggregate.ThrottleRetries, Is.EqualTo(before.ThrottleRetries));
                Assert.That(aggregate.LatencyBuckets, Is.EqualTo(before.LatencyBuckets));
                Assert.That(aggregate.SliceReads, Is.EqualTo(expectedReads));
                Assert.That(aggregate.ThrottleRetries, Is.EqualTo(expectedRetries));
                Assert.That(aggregate.LatencyBuckets, Is.EqualTo(expectedBuckets));
                Assert.That(
                    a.Read().ForegroundLatencySamples + b.Read().ForegroundLatencySamples,
                    Is.EqualTo(expectedTargetedReads),
                    "each targeted slice read also lands on its own target");
            });
        }
        finally
        {
            ReplayStoragePressure.ResetForTest();
        }
    }
}
