using System.Collections.Concurrent;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice;
using Orleans.Lattice.BPlusTree;
using VehicleFleetSimulator.AzureThroughput.Engine;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>
/// Pins the structural scenario (#6947): its settings, what each kind of writer sends, its
/// accounting of failures, and the timed-region reporter that goes with it.
/// </summary>
[TestFixture]
public class BenchStructuralTests
{
    private static BenchStructuralSettings Settings(params (string Name, string Value)[] values) =>
        BenchStructuralSettings.FromEnvironment(name => values.FirstOrDefault(v => v.Name == name).Value);

    /// <summary>Runs until <paramref name="isEnough"/>, however long the host takes for it.</summary>
    private static async Task<List<string>> RunAsync(BenchStructuralSettings settings, ILattice lattice, Func<bool> isEnough)
    {
        var log = new ConcurrentQueue<string>();
        var scenario = new BenchStructuralScenario(settings, _ => lattice, log.Enqueue, steadyFrom: TimeSpan.Zero);
        await scenario.PrepareAsync(CancellationToken.None);
        using var enough = new CancellationTokenSource();
        var run = scenario.RunAsync(TimeSpan.FromMinutes(1), enough.Token);
        while (!run.IsCompleted && !isEnough())
            await Task.Delay(10);
        await enough.CancelAsync();
        await run;
        scenario.ReportFinal();
        return [.. log];
    }

    private static ILattice Lattice(ConcurrentQueue<string> calls)
    {
        var lattice = Substitute.For<ILattice>();
        lattice.SetManyAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>()).Returns(async call =>
        {
            calls.Enqueue("set " + call.Arg<List<KeyValuePair<string, byte[]>>>()[0].Key);
            await Task.Delay(5);
        });
        lattice.DeleteRangeAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(call =>
        {
            calls.Enqueue($"delete {call.ArgAt<string>(0)} {call.ArgAt<string>(1)}");
            return Task.FromResult(1);
        });
        return lattice;
    }

    private static readonly (string, string)[] NoBackground =
    [
        ("BENCH_STRUCTURAL_READ_RATE", "0"), ("BENCH_STRUCTURAL_WRITE_RATE", "0"),
        ("BENCH_STRUCTURAL_SCAN_RATE", "0"), ("BENCH_STRUCTURAL_SAGA_RATE", "0"),
        ("BENCH_STRUCTURAL_BACKGROUND_KEYS", "64"), ("BENCH_STRUCTURAL_VALUE_BYTES", "8"),
    ];

    [Test]
    public void The_scenario_is_off_unless_it_is_named()
    {
        Assert.Multiple(() =>
        {
            Assert.That(Settings().Enabled, Is.False);
            Assert.That(Settings(("BENCH_STRUCTURAL_SCENARIO", "split-batch")).Kind, Is.EqualTo(BenchStructuralKind.SplitBatch));
            Assert.That(Settings(("BENCH_STRUCTURAL_SCENARIO", "range-delete")).Kind, Is.EqualTo(BenchStructuralKind.RangeDelete));
            Assert.Throws<ArgumentException>(() => Settings(("BENCH_STRUCTURAL_SCENARIO", "splits")));
        });
    }

    [Test]
    public async Task Split_batches_write_only_new_keys()
    {
        var calls = new ConcurrentQueue<string>();
        await RunAsync(Settings([("BENCH_STRUCTURAL_SCENARIO", "split-batch"), .. NoBackground]), Lattice(calls),
            () => calls.Count(static call => call.StartsWith("set s", StringComparison.Ordinal)) > 2);

        var batches = calls.Where(static c => c.StartsWith("set s", StringComparison.Ordinal)).ToList();
        Assert.Multiple(() =>
        {
            Assert.That(batches, Has.Count.GreaterThan(1));
            Assert.That(batches, Is.Unique);
            Assert.That(calls, Has.None.StartsWith("delete"));
        });
    }

    [Test]
    public async Task Acknowledged_keys_that_come_back_absent_are_counted()
    {
        var calls = new ConcurrentQueue<string>();
        var asked = new ConcurrentQueue<string>();
        var askedMany = new ConcurrentQueue<int>();
        var lattice = Lattice(calls);
        lattice.GetAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(call =>
        {
            // Absent the first time it is asked for, and there when it is asked for again.
            var isFirst = !asked.Contains(call.Arg<string>());
            asked.Enqueue(call.Arg<string>());
            return Task.FromResult<byte[]?>(isFirst ? null : [1]);
        });
        lattice.GetManyAsync(Arg.Any<List<string>>(), Arg.Any<CancellationToken>()).Returns(call =>
        {
            var keys = call.Arg<List<string>>();
            askedMany.Enqueue(keys.Count);
            return Task.FromResult(keys.Skip(1).ToDictionary(static k => k, static _ => new byte[] { 1 }));
        });
        var gotOrSet = 0;
        lattice.GetOrSetAsync(Arg.Any<string>(), Arg.Any<byte[]>(), Arg.Any<CancellationToken>()).Returns(_ =>
        {
            Interlocked.Increment(ref gotOrSet);
            return Task.FromResult<byte[]?>([1]);
        });

        var log = await RunAsync(
            Settings([("BENCH_STRUCTURAL_SCENARIO", "split-batch"), ("BENCH_STRUCTURAL_READBACK_RATE", "50"), ("BENCH_STRUCTURAL_READBACKMANY_RATE", "50"), ("BENCH_STRUCTURAL_GETORSET_RATE", "50"), .. NoBackground]),
            lattice,
            () => asked.Count > 4 && askedMany.Count > 1 && Volatile.Read(ref gotOrSet) > 1);
        var misses = log.Where(static l => l.Contains("structural-miss op=read-back ", StringComparison.Ordinal)).ToList();

        Assert.Multiple(() =>
        {
            Assert.That(asked, Has.Count.GreaterThan(1));
            Assert.That(asked, Has.All.StartsWith("s00/"));
            Assert.That(log, Has.Some.Match(@"structural-final op=read-back .* failed=0 shed=0 absent=" + misses.Count + "$"));
            Assert.That(misses, Is.Not.Empty);
            Assert.That(misses, Has.All.Match(@"key=s00/\S+ .* rereads=1 foundAfterMs="));
            Assert.That(log, Has.Some.Match($@"structural-final op=read-back-many .* absent={askedMany.Count} keys={askedMany.Sum()}$"));
            Assert.That(log, Has.Some.Match(@"structural-final op=get-or-set count=[1-9].* absent=0$"));
        });
    }

    [Test]
    public async Task Range_deletes_remove_exactly_the_round_before()
    {
        var calls = new ConcurrentQueue<string>();
        await RunAsync(
            Settings([("BENCH_STRUCTURAL_SCENARIO", "range-delete"), ("BENCH_STRUCTURAL_ROUND_BATCHES", "2"), .. NoBackground]),
            Lattice(calls),
            () => calls.Count > 7);

        Assert.That(calls.Skip(1).Take(6), Is.EqualTo(new[]
        {
            "set r00-00000000/0000000000000000",
            "set r00-00000000/0000000000000020",
            "set r00-00000001/0000000000000000",
            "set r00-00000001/0000000000000020",
            "delete r00-00000000/ r00-000000000",
            "set r00-00000002/0000000000000000",
        }));
    }

    [Test]
    public async Task A_failing_background_operation_is_counted_by_class_and_stops_nothing()
    {
        var calls = new ConcurrentQueue<string>();
        var lattice = Lattice(calls);
        lattice.SetManyAtomicAsync(Arg.Any<List<KeyValuePair<string, byte[]>>>(), Arg.Any<CancellationToken>()).Returns(_ =>
        {
            calls.Enqueue("saga");
            return Task.FromException(new TimeoutException());
        });
        lattice.GetAsync(Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(_ =>
        {
            calls.Enqueue("read");
            return Task.FromResult<byte[]?>([1]);
        });
        var settings = Settings(
            ("BENCH_STRUCTURAL_SCENARIO", "split-batch"), ("BENCH_STRUCTURAL_SAGA_RATE", "50"), ("BENCH_STRUCTURAL_READ_RATE", "50"),
            ("BENCH_STRUCTURAL_WRITE_RATE", "0"), ("BENCH_STRUCTURAL_SCAN_RATE", "0"),
            ("BENCH_STRUCTURAL_BACKGROUND_KEYS", "64"), ("BENCH_STRUCTURAL_VALUE_BYTES", "8"));

        var log = await RunAsync(settings, lattice,
            () => calls.Count(static call => call == "saga") > 1 && calls.Count(static call => call == "read") > 1 && calls.Any(static call => call.StartsWith("set s", StringComparison.Ordinal)));

        Assert.Multiple(() =>
        {
            Assert.That(log, Has.Some.Match(@"structural-final op=saga count=0 .* total=0 failed=[1-9]"));
            Assert.That(log, Has.Some.Contains("structural-failures op=saga class=TimeoutException"));
            Assert.That(log, Has.Some.Match(@"structural-final op=read count=[1-9]"));
            Assert.That(log, Has.Some.Match(@"structural-summary scenario=split-batch .* keysWritten=[1-9]"));
        });
    }

    [Test]
    public void Leaf_sizes_are_reported_by_nearest_rank()
    {
        var leaves = Enumerable.Range(0, 10).Select(static i => new LeafStats { LiveKeys = i, StateBytes = i * 100 }).ToList();

        Assert.That(BenchLeafWalk.Format(leaves), Does.EndWith(
            "structural-leaves count=10 empty=1 keysP50=4 keysP90=8 keysMax=9 bytesP50=400 bytesP90=800 bytesMax=900 bytesTotal=4500"));
        Assert.That(BenchLeafWalk.Format([]), Does.Contain("count=0 empty=0 keysP50=0"));
    }

    [Test]
    public void The_region_reporter_pairs_a_region_by_grain_and_ignores_the_rest()
    {
        using var reporter = new RegionLatencyReporter();
        reporter.Observe("shard.serial-turn", "a", begin: true);
        reporter.Observe("shard.serial-turn", "b", begin: true);
        reporter.Observe("shard.serial-turn", "a", begin: false);
        reporter.Observe("shard.serial-turn", "never-begun", begin: false);
        reporter.Observe("leaf.timer.digest", "a", begin: true);
        reporter.Observe("leaf.timer.digest", "a", begin: false);
        var lines = new List<string>();

        reporter.WriteWindow(lines.Add);

        Assert.That(lines, Has.Count.EqualTo(1));
        Assert.That(lines[0], Does.Contain("region=shard.serial-turn count=1 "));
    }
}