namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Import;

/// <summary>
/// The arithmetic of the bounded-memory proof (#5475), on readings recorded by real CI runs
/// of <see cref="ImportMemoryTests"/>: the growth an import is charged with must be memory the
/// file's import added, not memory the server garbage collector happened to return between
/// the warm-up and the baseline.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class WorkingSetGrowthTests
{
    private const long Mb = 1024L * 1024;

    /// <summary>
    /// Explorer Journeys run 41236623388, first attempt, west-silo-0 during the 200 MB upsert:
    /// the warm-up took the silo to 498.6 MB, the collector returned about 100 MB before the
    /// baseline was read (399.9 MB), and the 200 MB import peaked at 516.4 MB. The import
    /// added 17.8 MB to the working set the same path had already reached; it was charged
    /// with 116.5 MB.
    /// </summary>
    [Test]
    public void Growth_is_measured_from_the_working_set_the_warm_up_reached_not_from_a_collected_baseline()
    {
        var reading = new WorkingSetGrowth("west-silo-0", Baseline: 3999 * Mb / 10, Peak: 5164 * Mb / 10, Samples: 94)
        {
            WarmUpPeak = 4986 * Mb / 10,
        };

        Assert.That(reading.Growth, Is.EqualTo(reading.Peak - reading.WarmUpPeak));
    }

    /// <summary>
    /// When the baseline is above the warm-up's peak, the baseline is the reference: the
    /// import is charged with what it added above the larger of the two.
    /// </summary>
    [Test]
    public void Growth_is_measured_from_the_baseline_when_it_is_above_the_warm_up_peak()
    {
        var reading = new WorkingSetGrowth("west-silo-0", Baseline: 5093 * Mb / 10, Peak: 5470 * Mb / 10, Samples: 113)
        {
            WarmUpPeak = 5038 * Mb / 10,
        };

        Assert.That(reading.Growth, Is.EqualTo(reading.Peak - reading.Baseline));
    }

    /// <summary>
    /// Explorer Journeys run 48928555192, second attempt, west-silo-1 during the 200 MB upsert
    /// (#6685): one sample caught 651.5 MB, 112.6 MB above the 538.9 MB warm-up peak, while the
    /// live heap grew 34.6 MB and the working set settled at 508.3 MB. A commit the collector
    /// holds for fewer samples than the window is reported but not charged.
    /// </summary>
    [Test]
    public void A_transient_working_set_spike_is_not_charged_against_the_ceiling()
    {
        long[] series = [520 * Mb, 545 * Mb, 6515 * Mb / 10, 6400 * Mb / 10, 590 * Mb, 560 * Mb, 552 * Mb, 548 * Mb, 551 * Mb, 549 * Mb, 546 * Mb, 509 * Mb];
        var reading = new WorkingSetGrowth("west-silo-1", Baseline: 4965 * Mb / 10, Peak: series.Max(), Samples: series.Length)
        {
            HeldPeak = WorkingSetSampler.HeldPeak(4965 * Mb / 10, series, WorkingSetSampler.HeldWindow),
            WarmUpPeak = 5389 * Mb / 10,
        };

        Assert.Multiple(() =>
        {
            Assert.That(reading.Peak - reading.WarmUpPeak, Is.GreaterThan(ImportMemoryTests.WorkingSetCeilingBytes));
            Assert.That(reading.Growth, Is.LessThan(ImportMemoryTests.WorkingSetCeilingBytes));
        });
    }

    /// <summary>
    /// A process whose working set grows with the file holds that growth for the rest of the
    /// import, so its held peak carries it and the ceiling still trips.
    /// </summary>
    [Test]
    public void A_working_set_that_grows_with_the_file_still_trips_the_ceiling()
    {
        long[] series = [.. Enumerable.Range(0, 40).Select(i => 540 * Mb + (i * 5 * Mb))];
        var reading = new WorkingSetGrowth("west-silo-1", Baseline: 4965 * Mb / 10, Peak: series.Max(), Samples: series.Length)
        {
            HeldPeak = WorkingSetSampler.HeldPeak(4965 * Mb / 10, series, WorkingSetSampler.HeldWindow),
            WarmUpPeak = 5389 * Mb / 10,
        };

        Assert.That(reading.Growth, Is.GreaterThanOrEqualTo(ImportMemoryTests.WorkingSetCeilingBytes));
    }

    /// <summary>
    /// The live heap the proof gates on is charged with the largest forced-collection reading
    /// taken while the import ran or once it settled, so memory the import left behind counts
    /// as much as memory it held in flight.
    /// </summary>
    [Test]
    public void Live_growth_is_the_larger_of_the_peak_and_the_settled_reading_above_the_baseline()
    {
        var held = new WorkingSetGrowth("west-silo-0", Baseline: 400 * Mb, Peak: 420 * Mb, Samples: 90)
        {
            LiveBaseline = 120 * Mb,
            LivePeak = 130 * Mb,
            LiveAfter = 125 * Mb,
        };
        var left = held with { LiveAfter = 140 * Mb };
        var unread = held with { LiveBaseline = null };

        Assert.Multiple(() =>
        {
            Assert.That(held.LiveGrowth, Is.EqualTo(10 * Mb));
            Assert.That(left.LiveGrowth, Is.EqualTo(20 * Mb));
            Assert.That(unread.LiveGrowth, Is.Null);
        });
    }

    /// <summary>
    /// The in-flight bound reads the held peak when there is one (#6337), so a single reading
    /// above it is reported but not charged.
    /// </summary>
    [Test]
    public void Live_in_flight_is_measured_from_the_held_peak()
    {
        var reading = new WorkingSetGrowth("west-silo-0", Baseline: 400 * Mb, Peak: 420 * Mb, Samples: 90)
        {
            LiveBaseline = 177 * Mb,
            LivePeak = 216 * Mb,
            LiveAfter = 180 * Mb,
        };

        Assert.Multiple(() =>
        {
            Assert.That(reading.LiveInFlight, Is.EqualTo(36 * Mb));
            Assert.That((reading with { LiveHeldPeak = 190 * Mb }).LiveInFlight, Is.EqualTo(10 * Mb));
        });
    }
}
