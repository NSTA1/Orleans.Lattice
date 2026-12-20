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
}
