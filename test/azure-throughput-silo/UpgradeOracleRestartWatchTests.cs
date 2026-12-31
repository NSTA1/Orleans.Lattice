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

    // Long enough on a busy host for the reads a test needs, and over at once for a watch that ends by itself.
    private static readonly TimeSpan EndsByItself = TimeSpan.FromMinutes(1);

    private Task WatchAsync(Func<string, Task<int>> read, TimeSpan? duration = null) => _watch.WatchAsync(
        "s", recent: TimeSpan.FromMinutes(1), duration ?? TimeSpan.FromSeconds(1), interval: TimeSpan.FromMilliseconds(10), (_, key) => read(key), static (_, _) => Task.FromResult("leaf=l"));

    [Test]
    public async Task A_key_that_comes_back_is_reported_with_how_long_it_was_missing()
    {
        var reads = 0;
        await WatchAsync(_ => Task.FromResult(++reads < 4 ? OracleModel.Absent : 1), EndsByItself);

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
    public async Task Reading_every_key_tells_a_lost_row_from_a_late_one_and_expects_deleted_keys_to_be_absent()
    {
        Write("late", 1);
        Write("deleted", OracleModel.Absent);
        Write("undone", OracleModel.Absent);
        Write("rewritten", 1);
        Write("silent", 1);
        Write("touched", 1);
        _watch.Touch("t", "touched");
        var refusals = 1;

        await _watch.ReadAllAsync(
            "s", patience: TimeSpan.FromSeconds(30), duration: TimeSpan.FromSeconds(2), interval: TimeSpan.FromMilliseconds(10),
            (_, keys) => refusals-- > 0
                ? throw new TimeoutException()
                : Task.FromResult<IReadOnlyDictionary<string, int>>(new Dictionary<string, int> { ["undone"] = 1 }),
            async (_, key) =>
            {
                if (key == "rewritten")
                {
                    await Task.Delay(50);
                    _watch.Touch("t", key);
                }

                return key switch { "silent" => throw new TimeoutException(), "k" or "rewritten" => OracleModel.Absent, _ => 1 };
            },
            static (_, _) => Task.FromResult("leaf=l"));

        Assert.Multiple(() =>
        {
            Assert.That(_said.First(), Does.Contain("known=6 checked=6 wrong=5 followed=5 stillWrong=2 noAnswer=1 touchedLater=1 rightLater=1 unread=0"));
            Assert.That(_said.Skip(1).Take(2), Has.All.Contains("still wrong after"), "the lost keys are named first");
            Assert.That(_said.Last(), Does.Contain("t late").And.Contain("right again after"));
            Assert.That(_said, Has.Some.Contains("t k: found version 0").And.Some.Contains("t undone: found version 1, acknowledged version 0"));
            Assert.That(_said, Has.None.Contains("t deleted").And.None.Contains("t touched"));
            Assert.That(_counters["live:after-start-wrong"], Is.EqualTo(5));
        });
    }

    [Test]
    public async Task More_wrong_keys_than_can_be_followed_are_counted_and_never_hide_a_lost_one()
    {
        for (var i = 0; i < 300; i++)
        {
            Write($"late{i:000}", 1);
        }

        await _watch.ReadAllAsync(
            "s", patience: TimeSpan.FromSeconds(5), duration: TimeSpan.FromMilliseconds(100), interval: TimeSpan.FromMilliseconds(10),
            static (_, _) => Task.FromResult<IReadOnlyDictionary<string, int>>(new Dictionary<string, int>()),
            static (_, key) => Task.FromResult(key.EndsWith('7') ? OracleModel.Absent : 1),
            static (_, _) => Task.FromResult("leaf=l"));

        var lost = int.Parse(System.Text.RegularExpressions.Regex.Match(_said.First(), @"stillWrong=(\d+)").Groups[1].Value);
        Assert.Multiple(() =>
        {
            Assert.That(_said.First(), Does.Contain("wrong=301 followed=256"));
            Assert.That(lost, Is.Positive);
            Assert.That(_said.Skip(1).Take(lost), Has.All.Contains("still wrong after"));
        });
    }

    [Test]
    public async Task A_key_written_again_while_it_is_followed_is_not_still_wrong()
    {
        var reads = 0;
        await WatchAsync(key =>
        {
            if (++reads == 3)
            {
                _watch.Touch("t", key);
            }

            return Task.FromResult(OracleModel.Absent);
        }, EndsByItself);

        Assert.That(_said.First(), Does.Contain("wrong=1 stillWrong=0 touchedLater=1"));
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

    [Test]
    public async Task Reading_only_the_batch_keys_leaves_the_others_out_and_says_what_it_read()
    {
        Write("g0/00/00000001", 2);
        Write("w00/00000001", 1);
        var asked = new List<string>();

        await _watch.ReadAllAsync(
            "s", patience: TimeSpan.FromSeconds(5), duration: TimeSpan.FromMilliseconds(50), interval: TimeSpan.FromMilliseconds(10),
            (_, keys) =>
            {
                asked.AddRange(keys);
                return Task.FromResult<IReadOnlyDictionary<string, int>>(keys.ToDictionary(static key => key, static _ => 2));
            },
            (_, _) => Task.FromResult(2),
            (_, _) => Task.FromResult(""),
            "batches-before-stop",
            OracleWorkload.IsBatchKey);

        Assert.Multiple(() =>
        {
            Assert.That(asked, Is.EqualTo(new[] { "g0/00/00000001" }));
            Assert.That(_said.Single(), Does.StartWith("batches-before-stop s known=1 checked=1 wrong=0 "));
        });
    }

    [Test]
    public async Task Keys_that_are_never_answered_do_not_keep_the_others_unread()
    {
        for (var i = 0; i < 160; i++)
        {
            Write($"a{i:d3}", 1);
        }

        Write("b", 1);

        await _watch.ReadAllAsync(
            "s", patience: TimeSpan.FromSeconds(3), duration: TimeSpan.FromMilliseconds(50), interval: TimeSpan.FromMilliseconds(5),
            (_, keys) => keys[0].StartsWith('a')
                ? throw new TimeoutException()
                : Task.FromResult<IReadOnlyDictionary<string, int>>(keys.ToDictionary(static key => key, static _ => 1)),
            (_, _) => Task.FromResult(1),
            (_, _) => Task.FromResult(""));

        Assert.That(_said.Single(), Does.Contain("known=162 checked=2 wrong=0").And.Contain("unread=160 "));
    }
}
