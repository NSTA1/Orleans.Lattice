using System.Collections.Concurrent;
using Orleans.Lattice.Benchmark.UpgradeOracle;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Pins what the oracle reports after a silo stopped (#6979): a key it calls wrong must be one nothing else explains.</summary>
[TestFixture]
public class UpgradeOracleRestartWatchTests
{
    private OracleCounters _counters = null!;
    private ConcurrentQueue<string> _said = null!;
    private OracleRestartWatch _watch = null!;

    [SetUp]
    public void SetUp()
    {
        _counters = new OracleCounters();
        _said = new ConcurrentQueue<string>();
        _watch = new OracleRestartWatch(_counters, _said.Enqueue);
        Write("k", 1);
    }

    private void Write(string key, int version)
    {
        _watch.Touch("t", key);
        _watch.Acknowledge("t", key, version);
    }

    private Task WatchAsync(Func<string, Task<int>> read) => _watch.WatchAsync(
        "s", recent: TimeSpan.FromMinutes(1), duration: TimeSpan.FromMilliseconds(300), interval: TimeSpan.FromMilliseconds(10), (_, key) => read(key), static (_, _) => Task.FromResult("leaf=l"));

    [Test]
    public async Task A_key_that_comes_back_is_reported_with_how_long_it_was_missing()
    {
        var reads = 0;
        await WatchAsync(_ => Task.FromResult(++reads < 4 ? OracleModel.Absent : 1));

        Assert.Multiple(() =>
        {
            Assert.That(_said.First(), Does.Contain("keys=1 answered=1 wrong=1 stillWrong=0"));
            Assert.That(_said.Last(), Does.Contain("t k: found version 0, acknowledged version 1").And.Contain("right again after").And.Contain("3 wrong answers; leaf=l"));
            Assert.That(_counters["live:after-stop-wrong"], Is.EqualTo(1));
        });
    }

    [Test]
    public async Task A_key_that_stays_missing_is_still_wrong_and_a_failed_read_is_no_answer()
    {
        Write("unanswered", 1);
        await WatchAsync(key => key == "k" ? Task.FromResult(OracleModel.Absent) : throw new TimeoutException());

        Assert.That(_said.First(), Does.Contain("keys=2 answered=1 wrong=1 stillWrong=1"));
    }

    [Test]
    public async Task A_key_another_write_has_started_on_is_left_alone()
    {
        Write("before", 1);
        _watch.Touch("t", "before");
        await WatchAsync(key =>
        {
            _watch.Touch("t", key);
            return Task.FromResult(OracleModel.Absent);
        });

        Assert.Multiple(() =>
        {
            Assert.That(_said, Has.Count.EqualTo(1));
            Assert.That(_said.First(), Does.Contain("keys=1 answered=0 wrong=0"));
            Assert.That(_counters.Format("live:"), Is.Empty);
        });
    }
}
