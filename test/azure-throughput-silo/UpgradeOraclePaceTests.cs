using System.Diagnostics;
using Orleans.Lattice.Benchmark.UpgradeOracle;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Pins the write rate that the upgrade oracle holds until the full load is asked for (#6949).</summary>
[TestFixture]
public class UpgradeOraclePaceTests
{
    [Test]
    public async Task Concurrent_writes_are_let_through_one_at_a_time_at_the_rate()
    {
        var pace = new OraclePace(100, TimeProvider.System);
        var clock = Stopwatch.StartNew();

        await Task.WhenAll(Enumerable.Range(0, 21).Select(_ => pace.WaitAsync()));

        Assert.That(clock.Elapsed, Is.GreaterThan(TimeSpan.FromMilliseconds(180)), "the last of 21 waits for 20 turns of 10 ms");
    }

    [Test]
    public async Task Lifting_it_releases_the_writes_that_wait_and_all_later_ones()
    {
        var pace = new OraclePace(0.001, TimeProvider.System);
        await pace.WaitAsync();
        var waiting = pace.WaitAsync();
        Assert.That(waiting.IsCompleted, Is.False);

        pace.Lift();

        await waiting.WaitAsync(TimeSpan.FromSeconds(10));
        await pace.WaitAsync().WaitAsync(TimeSpan.FromSeconds(10));
    }

    [TestCase("refill", true)]
    [TestCase("saga-cross-tree", true)]
    [TestCase("get", false)]
    [TestCase("sweep", false)]
    public void Only_writes_are_paced(string operation, bool paced) =>
        Assert.That(OracleWriteRate.Counts(operation), Is.EqualTo(paced));
}
