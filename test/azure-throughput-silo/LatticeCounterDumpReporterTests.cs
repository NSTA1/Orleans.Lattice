using System.Diagnostics.Metrics;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>
/// Pins the opt-in lattice counter dump (issue #6902): every counter on the
/// lattice meter is totalled per low-cardinality tag set, histograms by call count,
/// and nothing outside the lattice meter is collected.
/// </summary>
[TestFixture]
public class LatticeCounterDumpReporterTests
{
    private static KeyValuePair<string, object?> Tag(string key, object? value) => new(key, value);

    [Test]
    public void Counters_are_totalled_per_kept_tag_set_and_histograms_by_call_count()
    {
        var reporter = new LatticeCounterDumpReporter(dumpSec: 1);
        using var listener = reporter.CreateListener();
        listener.Start();

        using var lattice = new Meter($"orleans.lattice.dumptest.{Guid.NewGuid():N}");
        using var other = new Meter($"other.dumptest.{Guid.NewGuid():N}");
        var replays = lattice.CreateCounter<long>("replays");
        var duration = lattice.CreateHistogram<double>("duration");
        var foreign = other.CreateCounter<long>("foreign");

        replays.Add(3, Tag("outcome", "completed"), Tag("tree", "t1"));
        replays.Add(4, Tag("outcome", "completed"), Tag("tree", "t2"), Tag("shard", 7));
        replays.Add(5, Tag("outcome", "faulted"));
        duration.Record(12.5, Tag("phase", "wal"));
        duration.Record(80.0, Tag("phase", "wal"));
        foreign.Add(9);

        Assert.Multiple(() =>
        {
            Assert.That(reporter.Totals["replays|outcome=completed"], Is.EqualTo(7),
                "tree and shard tags must not split a series");
            Assert.That(reporter.Totals["replays|outcome=faulted"], Is.EqualTo(5));
            Assert.That(reporter.Totals["duration|phase=wal"], Is.EqualTo(2),
                "a histogram is totalled by call count, not by recorded value");
            Assert.That(reporter.Totals.Keys.Any(k => k.StartsWith("foreign", StringComparison.Ordinal)), Is.False,
                "only the lattice meter is collected");
        });
    }

    [Test]
    public void Histograms_keep_their_sum_and_maximum_and_estate_tags_split_a_series()
    {
        // #6917: the deferral age is read as a mean and a maximum per work kind,
        // and estate transitions per target and state.
        var reporter = new LatticeCounterDumpReporter(dumpSec: 1);
        using var listener = reporter.CreateListener();
        listener.Start();

        using var lattice = new Meter($"orleans.lattice.dumptest.{Guid.NewGuid():N}");
        var age = lattice.CreateHistogram<double>("deferral_age");
        var transitions = lattice.CreateCounter<long>("transitions");

        age.Record(30, Tag("work", "wal_gc_pass"));
        age.Record(910, Tag("work", "wal_gc_pass"));
        transitions.Add(1, Tag("state", "shedding"), Tag("cause", "storage_stall"), Tag("target", "account:w0"));

        Assert.Multiple(() =>
        {
            Assert.That(reporter.Totals["deferral_age|work=wal_gc_pass"], Is.EqualTo(2));
            Assert.That(reporter.HistogramSummary("deferral_age|work=wal_gc_pass"), Is.EqualTo((940d, 910d)));
            Assert.That(reporter.Totals["transitions|state=shedding|cause=storage_stall|target=account:w0"], Is.EqualTo(1));
            Assert.That(reporter.HistogramSummary("transitions|state=shedding|cause=storage_stall|target=account:w0"), Is.Null,
                "a counter has no histogram summary");
        });
    }

    [Test]
    public void Allowlisted_gauges_report_their_latest_sample_summed_over_collapsed_tags()
    {
        // #6917: the resident leaf working set is state, read at each dump.
        var reporter = new LatticeCounterDumpReporter(dumpSec: 1);
        using var listener = reporter.CreateListener();
        listener.Start();

        using var lattice = new Meter($"orleans.lattice.dumptest.{Guid.NewGuid():N}");
        var resident = 5L;
        lattice.CreateObservableGauge(
            "orleans.lattice.leaf.residency.registrations",
            () => new[]
            {
                new Measurement<long>(resident, Tag("tree", "t1")),
                new Measurement<long>(3, Tag("tree", "t2")),
            });
        lattice.CreateObservableGauge("orleans.lattice.unlisted.gauge", () => 7L);

        reporter.SampleGauges(listener);
        resident = 9;
        reporter.SampleGauges(listener);

        Assert.Multiple(() =>
        {
            Assert.That(reporter.Gauges["orleans.lattice.leaf.residency.registrations"], Is.EqualTo(12),
                "the latest sample, summed over the tree tags the key drops");
            Assert.That(reporter.Gauges.ContainsKey("orleans.lattice.unlisted.gauge"), Is.False);
        });
    }
}
