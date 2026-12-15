namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Import;

/// <summary>
/// The verdict of the import's bounded-memory proof (#5558), on readings recorded by real CI
/// runs of <see cref="ImportMemoryTests"/> and on processes built to hold or leak the file. A
/// silo keeps some state the first time the upsert path runs through it, and whether the
/// quarter-size warm-up or the measured import pays for it varies from run to run; that
/// one-time state must not read as the file, and a process holding or leaking the file must
/// still fail.
/// </summary>
[TestFixture]
[Category("EndToEnd")]
public sealed class ImportMemoryBudgetTests
{
    private const long Mb = 1024L * 1024;
    private const long FileBytes = 200 * Mb;
    private const long WarmUpBytes = FileBytes / 4;

    /// <summary>
    /// Explorer Journeys run 41265312788 (job 124728475978), west-silo-0 during the 200 MB
    /// upsert: live baseline 140.6 MB, peak 176.0 MB, settled 162.1 MB, warm-up live growth
    /// 20.8 MB. The silo held 13.9 MB above its settled heap while the file streamed, and kept
    /// 21.5 MB of the state its first warm upsert path builds, which the warm-up had not built
    /// on this silo. The warm-up baseline is the lowest the recorded warm-up growth allows.
    /// </summary>
    [Test]
    public void A_silo_paying_its_one_time_state_in_the_measured_import_is_within_budget()
    {
        var reading = Recorded("west-silo-0", baseline: 1406, peak: 1760, settled: 1621, warmUpGrowth: 208);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Is.Empty);
    }

    /// <summary>
    /// Explorer Journeys run 41254018379, west-silo-1 during the 200 MB upsert: live baseline
    /// 140.7 MB, peak 179.3 MB, settled 168.8 MB, warm-up live growth 17.8 MB - 38.6 MB of
    /// live growth, of which 28.1 MB stayed once the import settled.
    /// </summary>
    [Test]
    public void The_largest_late_one_time_state_recorded_is_within_budget()
    {
        var reading = Recorded("west-silo-1", baseline: 1407, peak: 1793, settled: 1688, warmUpGrowth: 178);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Is.Empty);
    }

    /// <summary>
    /// Explorer Journeys run 41251581260, west-silo-1 during the 200 MB upsert: the warm-up
    /// built 50.8 MB of state and the import kept 2.2 MB more, the most any recorded silo
    /// kept across both imports.
    /// </summary>
    [Test]
    public void The_largest_one_time_state_recorded_across_both_imports_is_within_budget()
    {
        var reading = Recorded("west-silo-1", baseline: 1694, peak: 1856, settled: 1716, warmUpGrowth: 508);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Is.Empty);
    }

    /// <summary>
    /// Explorer Journeys run 45008970668 (job 137166900799), west-silo-1 during the 200 MB
    /// upsert: warm-up live baseline 143.4 MB, live baseline 188.5 MB, peak 246.3 MB, settled
    /// 245.7 MB - 0.7 MB in flight, read as keeping 102.2 MB because its heap had not yet come
    /// down (#6115). Judged on the heap it drains to, it passes; the in-flight bound still
    /// reads the settled heap, so draining further does not widen it.
    /// </summary>
    [Test]
    public void A_silo_that_drains_after_its_quiet_rounds_is_judged_on_its_drained_heap()
    {
        var reading = Reading(warmUpBaseline: 1434 * Mb / 10, baseline: 1885 * Mb / 10, peak: 2463 * Mb / 10, settled: 2457 * Mb / 10);

        Assert.Multiple(() =>
        {
            Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Has.Count.EqualTo(1), "the recorded reading, before the drain");
            Assert.That(ImportMemoryBudget.Violations(reading with { LiveDrained = 150 * Mb }, "upsert", FileBytes), Is.Empty);
            Assert.That((reading with { LiveDrained = 150 * Mb }).LiveInFlight, Is.EqualTo(reading.LiveInFlight));
        });
    }

    /// <summary>A process that keeps state past the hold is still read as keeping it.</summary>
    [Test]
    public void A_process_still_keeping_state_once_drained_fails()
    {
        var reading = Reading(warmUpBaseline: 120 * Mb, baseline: 125 * Mb, peak: 200 * Mb, settled: 199 * Mb) with { LiveDrained = 190 * Mb };

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Has.Count.EqualTo(1));
    }

    /// <summary>A process holding a quarter of the file while it streams, and releasing it after, fails.</summary>
    [Test]
    public void A_process_holding_a_quarter_of_the_file_in_flight_fails()
    {
        var reading = Reading(warmUpBaseline: 120 * Mb, baseline: 125 * Mb, peak: 125 * Mb + FileBytes / 4, settled: 126 * Mb);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Has.Count.EqualTo(1));
    }

    /// <summary>
    /// A process keeping three tenths of every byte that streams through it fails: it keeps
    /// 15 MB of the warm-up's file and 60 MB of the import's.
    /// </summary>
    [Test]
    public void A_process_keeping_a_share_of_every_byte_streamed_fails()
    {
        var keptByWarmUp = WarmUpBytes * 3 / 10;
        var keptByImport = FileBytes * 3 / 10;
        var reading = Reading(
            warmUpBaseline: 120 * Mb,
            baseline: 120 * Mb + keptByWarmUp,
            peak: 120 * Mb + keptByWarmUp + keptByImport,
            settled: 120 * Mb + keptByWarmUp + keptByImport);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Has.Count.EqualTo(1));
    }

    /// <summary>
    /// Explorer Journeys run 47507492607, west-silo-0 during the 200 MB upsert: 36.3 MB in
    /// flight (#6337). Its write-ahead log buffer is bounded, and the quarter-size warm-up
    /// fills it as fully as the import does, so a silo holding about as much during the
    /// warm-up is bounded, not growing with the file.
    /// </summary>
    [Test]
    public void A_silo_holding_its_bounded_pipeline_in_both_imports_is_within_budget()
    {
        var reading = Reading(warmUpBaseline: 140 * Mb, baseline: 150 * Mb, peak: 150 * Mb + 363 * Mb / 10, settled: 150 * Mb, warmUpInFlight: 30 * Mb);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Is.Empty);
    }

    /// <summary>Explorer Journeys run 47525442576, west-silo-0: 33.9 MB in flight against a comparable warm-up.</summary>
    [Test]
    public void A_silo_just_above_the_floor_with_a_comparable_warm_up_is_within_budget()
    {
        var reading = Reading(warmUpBaseline: 140 * Mb, baseline: 150 * Mb, peak: 150 * Mb + 339 * Mb / 10, settled: 150 * Mb, warmUpInFlight: 25 * Mb);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Is.Empty);
    }

    /// <summary>
    /// Explorer Journeys run 47616643736 (job 145978364185), west-silo-1 during the 200 MB
    /// upsert: 40.7 MB in flight against a 19.6 MB warm-up rise, 2.08x - a bounded pipeline
    /// filled further under runner load, not one growing with the file.
    /// </summary>
    [Test]
    public void A_silo_filling_its_bounded_pipeline_further_than_its_warm_up_is_within_budget()
    {
        var reading = Reading(warmUpBaseline: 140 * Mb, baseline: 150 * Mb, peak: 150 * Mb + 407 * Mb / 10, settled: 150 * Mb, warmUpInFlight: 21 * Mb / 10) with
        {
            WarmUpLiveGrowth = 196 * Mb / 10,
        };

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Is.Empty);
    }

    /// <summary>
    /// A process whose in-flight heap is four times its warm-up's - 12 MB for the quarter-size
    /// warm-up, 48 MB for the import, as a file-proportional buffer holds - fails, though it
    /// stays under a quarter of the file.
    /// </summary>
    [Test]
    public void A_process_whose_in_flight_heap_is_proportional_to_the_file_fails()
    {
        var reading = Reading(warmUpBaseline: 120 * Mb, baseline: 125 * Mb, peak: 173 * Mb, settled: 125 * Mb, warmUpInFlight: 12 * Mb);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Has.Count.EqualTo(1));
    }

    /// <summary>
    /// A process whose in-flight heap grows with the file - 8 MB for the quarter-size warm-up,
    /// 40 MB for the import - fails, though it stays under a quarter of the file.
    /// </summary>
    [Test]
    public void A_process_whose_in_flight_heap_grows_with_the_file_fails()
    {
        var reading = Reading(warmUpBaseline: 120 * Mb, baseline: 125 * Mb, peak: 165 * Mb, settled: 125 * Mb, warmUpInFlight: 8 * Mb);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Has.Count.EqualTo(1));
    }

    /// <summary>
    /// Explorer Journeys run 47539922123, west-silo-1: the warm-up rose 33.2 MB and settled
    /// still holding it, so its in-flight rise read 0.0 MB. The import's 32.8 MB in flight is
    /// the same bounded pipeline, judged against the warm-up's rise, not its zero in-flight.
    /// </summary>
    [Test]
    public void A_silo_whose_warm_up_settled_still_holding_its_pipeline_is_within_budget()
    {
        var reading = Reading(warmUpBaseline: 1469 * Mb / 10, baseline: 1881 * Mb / 10, peak: 2209 * Mb / 10, settled: 1813 * Mb / 10, warmUpInFlight: 0) with
        {
            WarmUpLiveGrowth = 332 * Mb / 10,
        };

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Is.Empty);
    }

    /// <summary>
    /// Explorer Journeys run 49053827756 (job 150889685674), the 200 MB upsert: west-silo-0
    /// held 40.6 MB in flight against an 11.2 MB warm-up rise, while west-silo-1 held 7.8 MB
    /// against 28.4 MB. The write-ahead log buffering of the one tree both imports write had
    /// moved between the silos; across the region the import held 48.4 MB against the
    /// warm-up's 39.6 MB, 1.2x, so neither silo is growing with the file.
    /// </summary>
    [Test]
    public void A_silo_carrying_buffering_its_region_moved_onto_it_is_within_budget()
    {
        var (silo0, silo1) = RecordedRegion();

        Assert.Multiple(() =>
        {
            Assert.That(ImportMemoryBudget.Violations(silo0, "upsert", FileBytes), Has.Count.EqualTo(1), "judged on its own");
            Assert.That(ImportMemoryBudget.Violations(silo0, "upsert", FileBytes, [silo0, silo1]), Is.Empty);
            Assert.That(ImportMemoryBudget.Violations(silo1, "upsert", FileBytes, [silo0, silo1]), Is.Empty);
        });
    }

    /// <summary>
    /// The same region with a write path whose buffering grows with the file: every silo holds
    /// four times its warm-up's rise in flight, so the region's total does too and the silo
    /// over its own ratio still fails.
    /// </summary>
    [Test]
    public void A_region_whose_in_flight_heap_grows_with_the_file_still_fails()
    {
        var (silo0, silo1) = RecordedRegion();
        silo1 = silo1 with { LiveHeldPeak = silo1.LiveBaseline + (4 * 284 * Mb / 10) };

        Assert.That(ImportMemoryBudget.Violations(silo0, "upsert", FileBytes, [silo0, silo1]), Has.Count.EqualTo(1));
    }

    /// <summary>A region whose other silo's warm-up was never read does not excuse a silo over its own ratio.</summary>
    [Test]
    public void A_region_with_an_unread_silo_does_not_excuse_a_silo_over_its_ratio()
    {
        var (silo0, silo1) = RecordedRegion();
        silo1 = silo1 with { WarmUpLiveGrowth = null, WarmUpLiveInFlight = null };

        Assert.That(ImportMemoryBudget.Violations(silo0, "upsert", FileBytes, [silo0, silo1]), Has.Count.EqualTo(1));
    }

    /// <summary>A process above the floor whose warm-up was never read fails rather than passing unjudged.</summary>
    [Test]
    public void A_process_above_the_floor_without_a_warm_up_reading_fails()
    {
        var reading = Reading(warmUpBaseline: 120 * Mb, baseline: 125 * Mb, peak: 165 * Mb, settled: 125 * Mb);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Has.Count.EqualTo(1));
    }

    /// <summary>A process whose live heap was never read fails rather than passing unread.</summary>
    [Test]
    public void A_process_whose_live_heap_was_never_read_fails()
    {
        var reading = new WorkingSetGrowth("west-silo-0", Baseline: 400 * Mb, Peak: 420 * Mb, Samples: 90);

        Assert.That(ImportMemoryBudget.Violations(reading, "upsert", FileBytes), Is.Not.Empty);
    }

    /// <summary>
    /// Explorer Journeys run 49486867978 (job 152343841350), the 200 MB upsert (#6808):
    /// west-silo-0 baseline 455.6 MB, warm-up held peak 581.8 MB, held peak 630.1 MB;
    /// west-silo-1 baseline 430.5 MB, warm-up held peak 549.8 MB, held peak 652.9 MB. The
    /// import's buffering moved onto west-silo-1, which held 103.1 MB above its own warm-up held
    /// peak but 96.2 MB above its baseline plus west-silo-0's 126.2 MB warm-up headroom.
    /// </summary>
    [Test]
    public void ChargedWorkingSetGrowth_buffering_shifted_between_silos_is_under_the_ceiling()
    {
        var (silo0, silo1) = ShiftedRegion();
        var region = new[] { silo0, silo1 };

        Assert.Multiple(() =>
        {
            Assert.That(silo1.Growth, Is.GreaterThanOrEqualTo(ImportMemoryTests.WorkingSetCeilingBytes), "judged on its own warm-up, as before #6808");
            Assert.That(ImportMemoryBudget.ChargedWorkingSetGrowth(silo1, region), Is.LessThan(ImportMemoryTests.WorkingSetCeilingBytes));
            Assert.That(ImportMemoryBudget.ChargedWorkingSetGrowth(silo0, region), Is.LessThan(ImportMemoryTests.WorkingSetCeilingBytes));
        });
    }

    /// <summary>
    /// A silo whose working set grows with the file adds the 150 MB the two files differ by above
    /// the largest warm-up headroom in its region, and fails; so does every silo when each grows.
    /// </summary>
    [Test]
    public void ChargedWorkingSetGrowth_working_set_growing_with_the_file_exceeds_the_ceiling()
    {
        var (silo0, silo1) = ShiftedRegion();
        var grows = FileBytes - WarmUpBytes;
        var leaking1 = silo1 with { HeldPeak = silo1.Baseline + (silo0.WarmUpPeak!.Value - silo0.Baseline) + grows };
        var leaking0 = silo0 with { HeldPeak = silo0.WarmUpPeak!.Value + grows };

        Assert.Multiple(() =>
        {
            Assert.That(ImportMemoryBudget.ChargedWorkingSetGrowth(leaking1, [silo0, leaking1]), Is.GreaterThanOrEqualTo(ImportMemoryTests.WorkingSetCeilingBytes));
            Assert.That(ImportMemoryBudget.ChargedWorkingSetGrowth(leaking0, [leaking0, leaking1]), Is.GreaterThanOrEqualTo(ImportMemoryTests.WorkingSetCeilingBytes));
            Assert.That(ImportMemoryBudget.ChargedWorkingSetGrowth(leaking1, [leaking0, leaking1]), Is.GreaterThanOrEqualTo(ImportMemoryTests.WorkingSetCeilingBytes));
        });
    }

    /// <summary>The Explorer head is not a silo: it is not lent a silo's warm-up headroom.</summary>
    [Test]
    public void ChargedWorkingSetGrowth_process_outside_the_region_is_judged_on_its_own()
    {
        var (silo0, silo1) = ShiftedRegion();
        var head = new WorkingSetGrowth("explorer", Baseline: 300 * Mb, Peak: 420 * Mb, Samples: 200) { HeldPeak = 420 * Mb, WarmUpPeak = 310 * Mb };

        Assert.Multiple(() =>
        {
            Assert.That(ImportMemoryBudget.ChargedWorkingSetGrowth(head, [silo0, silo1]), Is.EqualTo(head.Growth));
            Assert.That(ImportMemoryBudget.ChargedWorkingSetGrowth(head), Is.EqualTo(head.Growth));
            Assert.That(head.Growth, Is.GreaterThanOrEqualTo(ImportMemoryTests.WorkingSetCeilingBytes));
        });
    }

    private static (WorkingSetGrowth Silo0, WorkingSetGrowth Silo1) ShiftedRegion() =>
    (
        new WorkingSetGrowth("west-silo-0", Baseline: 4556 * Mb / 10, Peak: 6301 * Mb / 10, Samples: 200) { HeldPeak = 6301 * Mb / 10, WarmUpPeak = 5818 * Mb / 10 },
        new WorkingSetGrowth("west-silo-1", Baseline: 4305 * Mb / 10, Peak: 6529 * Mb / 10, Samples: 200) { HeldPeak = 6529 * Mb / 10, WarmUpPeak = 5498 * Mb / 10 });

    /// <summary>
    /// A recorded reading, in tenths of a megabyte as the job printed them. Only the warm-up's
    /// growth was printed, not its baseline: the warm-up started at least that growth below the
    /// settled heap it ended on, which is the import's baseline, so the reading takes the
    /// lowest warm-up baseline the record allows - the one that charges the most.
    /// </summary>
    private static WorkingSetGrowth Recorded(string process, long baseline, long peak, long settled, long warmUpGrowth) =>
        new(process, Baseline: 400 * Mb, Peak: 420 * Mb, Samples: 200)
        {
            LiveBaseline = baseline * Mb / 10,
            LivePeak = peak * Mb / 10,
            LiveAfter = settled * Mb / 10,
            LiveSamples = 45,
            WarmUpLiveGrowth = warmUpGrowth * Mb / 10,
            WarmUpLiveBaseline = (baseline - warmUpGrowth) * Mb / 10,
        };

    private static (WorkingSetGrowth Silo0, WorkingSetGrowth Silo1) RecordedRegion() =>
    (
        Reading(warmUpBaseline: 1456 * Mb / 10, baseline: 1590 * Mb / 10, peak: 2059 * Mb / 10, settled: 1653 * Mb / 10, warmUpInFlight: 0) with
        {
            LiveHeldPeak = 2059 * Mb / 10,
            WarmUpLiveGrowth = 112 * Mb / 10,
        },
        Reading(warmUpBaseline: 1488 * Mb / 10, baseline: 1859 * Mb / 10, peak: 1937 * Mb / 10, settled: 1592 * Mb / 10, warmUpInFlight: 0) with
        {
            Process = "west-silo-1",
            LiveHeldPeak = 1937 * Mb / 10,
            WarmUpLiveGrowth = 284 * Mb / 10,
        });

    private static WorkingSetGrowth Reading(long warmUpBaseline, long baseline, long peak, long settled, long? warmUpInFlight = null) =>
        new("west-silo-0", Baseline: 400 * Mb, Peak: 420 * Mb, Samples: 200)
        {
            LiveBaseline = baseline,
            LivePeak = peak,
            LiveAfter = settled,
            LiveSamples = 45,
            WarmUpLiveBaseline = warmUpBaseline,
            WarmUpLiveInFlight = warmUpInFlight,
        };
}
