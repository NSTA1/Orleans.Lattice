using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Orleans.Lattice;
using VehicleFleetSimulator.AzureThroughput.Engine;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>
/// Pins the estate scenario (#6917): its settings, the backlog build (every tree
/// written every round, failures retried then counted lost), and the foreground
/// probe's failure classification and accounting.
/// </summary>
[TestFixture]
public class BenchEstateTests
{
    private static Func<string, string?> Env(params (string Name, string Value)[] values) =>
        name => values.FirstOrDefault(v => v.Name == name).Value;

    private static Task NoDelay(TimeSpan _, CancellationToken __) => Task.CompletedTask;

    [Test]
    public void Settings_are_off_when_no_trees_are_configured()
    {
        var settings = BenchEstateSettings.FromEnvironment(Env());

        Assert.Multiple(() =>
        {
            Assert.That(settings.Enabled, Is.False);
            Assert.That(settings.ProbeEnabled, Is.False);
        });
    }

    [Test]
    public void Settings_read_the_environment_and_clamp_out_of_range_values()
    {
        var settings = BenchEstateSettings.FromEnvironment(Env(
            ("BENCH_ESTATE_TREES", "12"),
            ("BENCH_ESTATE_ROUNDS", "3"),
            ("BENCH_ESTATE_PROBE_RATE", "40"),
            ("BENCH_ESTATE_PROBE_WRITE_PERCENT", "150"),
            ("BENCH_ESTATE_PROBE_CONCURRENCY", "0"),
            ("BENCH_ESTATE_KEYS_PER_TREE", "not-a-number")));

        Assert.Multiple(() =>
        {
            Assert.That(settings.Trees, Is.EqualTo(12));
            Assert.That(settings.Rounds, Is.EqualTo(3));
            Assert.That(settings.ProbeRatePerSec, Is.EqualTo(40));
            Assert.That(settings.ProbeWritePercent, Is.EqualTo(100));
            Assert.That(settings.ProbeConcurrency, Is.EqualTo(1));
            Assert.That(settings.KeysPerTree, Is.EqualTo(2048), "an unparseable value keeps the default");
            Assert.That(settings.ProbeEnabled, Is.True);
            Assert.That(BenchEstateSettings.TreeIdFor("t", 7), Is.EqualTo("t-estate-007"));
        });
    }

    [Test]
    public async Task Build_writes_every_tree_once_per_round_with_every_key()
    {
        var settings = BenchEstateSettings.FromEnvironment(Env(
            ("BENCH_ESTATE_TREES", "3"), ("BENCH_ESTATE_KEYS_PER_TREE", "5"), ("BENCH_ESTATE_ROUNDS", "2")));
        var lattices = Enumerable.Range(0, 3).Select(_ => Substitute.For<ILattice>()).ToArray();

        var result = await BenchEstate.BuildAsync(i => lattices[i], settings, _ => { }, default, NoDelay);

        Assert.That(result.Entries, Is.EqualTo(3 * 5 * 2));
        Assert.That(result.LostCalls, Is.Zero);
        foreach (var lattice in lattices)
        {
            await lattice.Received(2).SetManyAsync(
                Arg.Is<List<KeyValuePair<string, byte[]>>>(b => b.Count == 5 && b[4].Key == BenchEstateSettings.KeyFor(4)),
                Arg.Any<CancellationToken>());
        }
    }

    [Test]
    public async Task Build_retries_a_failed_call_and_counts_it_lost_only_after_every_attempt()
    {
        var settings = BenchEstateSettings.FromEnvironment(Env(
            ("BENCH_ESTATE_TREES", "2"), ("BENCH_ESTATE_KEYS_PER_TREE", "4"), ("BENCH_ESTATE_ROUNDS", "1")));
        var recovers = Substitute.For<ILattice>();
        recovers.SetManyAsync(default!, default).ReturnsForAnyArgs(
            _ => Task.FromException(new TimeoutException()),
            _ => Task.CompletedTask);
        var neverLands = Substitute.For<ILattice>();
        neverLands.SetManyAsync(default!, default).ThrowsAsyncForAnyArgs(new ShardActivationTimeoutException("cold"));
        var log = new List<string>();

        var result = await BenchEstate.BuildAsync(i => i == 0 ? recovers : neverLands, settings, l => { lock (log) log.Add(l); }, default, NoDelay);

        Assert.Multiple(() =>
        {
            Assert.That(result.Entries, Is.EqualTo(4), "only the recovered tree's keys landed");
            Assert.That(result.FailedAttempts, Is.EqualTo(1 + BenchEstate.MaxAttempts));
            Assert.That(result.LostCalls, Is.EqualTo(1));
            Assert.That(log, Has.Some.Contains("lost after 8 attempts class=ShardActivationTimeout"));
        });
    }

    [Test]
    public void ClassifyFailure_names_activation_timeouts_and_saturation_sources_anywhere_on_the_chain()
    {
        Assert.Multiple(() =>
        {
            Assert.That(BenchEstateProbe.ClassifyFailure(new InvalidOperationException("outer", new ShardActivationTimeoutException("cold"))),
                Is.EqualTo("ShardActivationTimeout"));
            Assert.That(BenchEstateProbe.ClassifyFailure(new AggregateException(new LatticeSaturatedException("busy", "t", LatticeSaturationSource.ReplayPermitAdmission))),
                Is.EqualTo("Saturated:ReplayPermitAdmission"));
            Assert.That(BenchEstateProbe.ClassifyFailure(new TimeoutException()), Is.EqualTo("TimeoutException"));
        });
    }

    [Test]
    public async Task Probe_times_reads_and_writes_and_books_failures_by_class()
    {
        var settings = BenchEstateSettings.FromEnvironment(Env(
            ("BENCH_ESTATE_TREES", "4"), ("BENCH_ESTATE_PROBE_RATE", "500"), ("BENCH_ESTATE_PROBE_WRITE_PERCENT", "50")));
        var lattice = Substitute.For<ILattice>();
        lattice.GetAsync(default!, default).ThrowsAsyncForAnyArgs(new ShardActivationTimeoutException("cold"));
        var log = new List<string>();
        var probe = new BenchEstateProbe(settings, _ => lattice, l => { lock (log) log.Add(l); });

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(400));
        await probe.RunAsync(cts.Token);
        probe.ReportFinal();

        Assert.Multiple(() =>
        {
            Assert.That(probe.Issued, Is.GreaterThan(0));
            Assert.That(log, Has.Some.StartsWith("[producer] estate-probe-failures op=read class=ShardActivationTimeout count="));
            Assert.That(log, Has.None.StartsWith("[producer] estate-probe-failures op=write"), "writes succeeded");
            Assert.That(log, Has.Some.Matches(@"estate-probe-summary issued=\d+ shed=\d+ reads=\d+ readFailed=\d+ writes=\d+ writeFailed=0"));
        });
    }

    [Test]
    public async Task Probe_counts_a_call_past_its_deadline_as_a_client_deadline()
    {
        var settings = BenchEstateSettings.FromEnvironment(Env(
            ("BENCH_ESTATE_TREES", "1"), ("BENCH_ESTATE_PROBE_RATE", "1000"),
            ("BENCH_ESTATE_PROBE_WRITE_PERCENT", "0"), ("BENCH_ESTATE_PROBE_TIMEOUT_SEC", "1"),
            ("BENCH_ESTATE_PROBE_CONCURRENCY", "2")));
        var lattice = Substitute.For<ILattice>();
        lattice.GetAsync(default!, default).ReturnsForAnyArgs(new TaskCompletionSource<byte[]?>().Task);
        var log = new List<string>();
        var probe = new BenchEstateProbe(settings, _ => lattice, l => { lock (log) log.Add(l); });

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(200));
        await probe.RunAsync(cts.Token);
        probe.ReportFinal();

        Assert.Multiple(() =>
        {
            Assert.That(probe.Issued, Is.EqualTo(2), "the concurrency cap holds every further due probe");
            Assert.That(probe.Shed, Is.GreaterThan(0));
            Assert.That(log, Has.Some.EqualTo("[producer] estate-probe-failures op=read class=ClientDeadline count=2"));
        });
    }
}
