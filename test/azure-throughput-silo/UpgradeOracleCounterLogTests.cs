using System.Diagnostics.Metrics;
using Orleans.Lattice.Benchmark.UpgradeSilo;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Pins what the upgrade silos print of an instrument (#6949).</summary>
[TestFixture]
public class UpgradeOracleCounterLogTests
{
    [Test]
    public void Each_kind_is_printed_when_it_changed_with_shards_added_up()
    {
        using var meter = new Meter("upgrade.counterlog.tests");
        var counter = meter.CreateCounter<long>("test.counter");
        var wait = meter.CreateHistogram<double>("test.wait");
        var queued = 3L;
        meter.CreateObservableGauge("test.gauge", () => queued);
        using var log = new CounterLog(new HashSet<string> { "test.counter", "test.wait", "test.gauge" }, TimeSpan.FromHours(1));

        counter.Add(2, new("tree", "a"), new("shard", 1));
        counter.Add(5, new("tree", "a"), new("shard", 2));
        wait.Record(1.5);
        wait.Record(4);
        var first = log.Changes();
        wait.Record(2);
        var second = log.Changes();

        Assert.Multiple(() =>
        {
            Assert.That(first, Is.EqualTo(new[] { "test.counter tree=a total=7", "test.gauge value=3", "test.wait count=2 sum=5.5 max=4" }));
            Assert.That(second, Is.EqualTo(new[] { "test.wait count=3 sum=7.5 max=2" }));
        });
    }
}
