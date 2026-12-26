using Orleans.Lattice.Benchmark.UpgradeOracle;

namespace VehicleFleetSimulator.AzureThroughput.Silo.Tests;

/// <summary>Pins how the oracle measures what a replacement did to the writes (#6949).</summary>
[TestFixture]
public class UpgradeOracleWriteRateTests
{
    private static readonly DateTime Start = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>One sample a second, with the writes per second that hold until each given second.</summary>
    private static OracleWriteRate Record(params (int Until, int PerSecond)[] rates)
    {
        var rate = new OracleWriteRate();
        var (second, total) = (0, 0L);
        rate.Sample(Start, 0);
        foreach (var (until, perSecond) in rates)
        {
            for (; second < until; second++)
            {
                total += perSecond;
                rate.Sample(Start.AddSeconds(second + 1), total);
            }
        }

        return rate;
    }

    [Test]
    public void A_stall_is_timed_from_the_start_of_the_stop_until_half_the_rate_is_back()
    {
        var rate = Record((100, 10), (160, 0), (200, 10));
        rate.Stopped("s", Start.AddSeconds(90));

        var slow = rate.Slowdowns().Single();

        Assert.Multiple(() =>
        {
            Assert.That(slow.Before, Is.EqualTo(10).Within(0.01));
            Assert.That(slow.HalfAgainAfter, Is.EqualTo(75), "half of ten seconds' writes are back at second 165");
            Assert.That(slow.BelowHalf, Is.EqualTo(59), "from second 106 to 164");
        });
    }

    [Test]
    public void A_rate_that_never_falls_or_never_returns_is_told_apart_and_each_stop_ends_at_the_next()
    {
        var rate = Record((200, 10), (300, 0));
        rate.Stopped("second", Start.AddSeconds(195));
        rate.Stopped("first", Start.AddSeconds(100));

        var slow = rate.Slowdowns();

        Assert.Multiple(() =>
        {
            Assert.That(slow.Select(static s => s.Name), Is.EqualTo(new[] { "first", "second" }));
            Assert.That(slow[0].HalfAgainAfter, Is.Zero);
            Assert.That(slow[0].BelowHalf, Is.Zero);
            Assert.That(slow[1].HalfAgainAfter, Is.Null);
            Assert.That(slow[1].BelowHalf, Is.GreaterThan(90));
        });
    }
}
