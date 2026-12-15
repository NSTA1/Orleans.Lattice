namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Import;

/// <summary>
/// The verdict of the bounded-memory proof for the streaming import (#5365, #5475, #5558):
/// what a process's live heap may do while a file of a given size is imported. It holds two
/// bounds, because a process's live heap rises for two different reasons during an import.
/// </summary>
/// <remarks>
/// <para>
/// <b>In flight.</b> While the file streams, a process holds the batches on their way through
/// it. That is bounded by the import's batching, not by the file. In flight is how far the
/// live heap's peak rises above both its settled baseline and the heap it settles to once the
/// import finishes, and it is judged by how it scales with the file (see the last paragraph).
/// </para>
/// <para>
/// <b>Kept.</b> The first time the upsert path runs through a silo, the silo keeps state the
/// path builds (#5558). Over 74 silo readings of the 200 MB upsert recorded by CI before this
/// verdict, that state came to at most 53 MB across the quarter-size warm-up and the import
/// together, and the 50 MB warm-up alone reached that much: four times the bytes added none.
/// Which of the two imports pays for it varies by run and by silo, and when the import paid
/// for most of it, a single bound on the import's growth above its baseline read it as the
/// file (35.3 MB on run 41265312788, 38.6 MB on run 41254018379, against 32 MiB). So what the
/// two imports keep is bounded together, from the settled heap before the warm-up to the
/// settled heap after the import: at most <see cref="KeptCeilingBytes"/>. A process keeping
/// about a quarter of every byte streamed through it fails even with no one-time state, and
/// every recorded silo carried 40 MB or more of that state, so in practice far less fails.
/// </para>
/// <para>
/// <b>Kept is read once the heap has drained.</b> A silo releases what a large upsert queued
/// on its own schedule, and on a slow run that comes after the heap has held level for the
/// sampler's quiet rounds (#6115). Run 45008970668 read west-silo-1 as keeping 102.2 MB, with
/// only 0.7 MB in flight: its settled heap had not yet come down. On the run before, the same
/// silo settled at 149.3 MB after the import, below the 181.0 MB it started it at, as state
/// queued by the warm-up was released late. So a
/// process still over this bound is settled further, for a bounded time, and what it kept is
/// read from <see cref="WorkingSetGrowth.LiveDrained"/>. The in-flight bound keeps reading
/// <see cref="WorkingSetGrowth.LiveAfter"/>, so the longer wait cannot widen it.
/// </para>
/// <para>
/// <b>In flight is read at a held peak.</b> The live heap is read about once a second, and on
/// a contended run a single reading can catch batches crossing a silo at the same instant. So
/// the peak the bound reads is
/// <see cref="WorkingSetGrowth.LiveHeldPeak"/>: the highest heap held across two consecutive
/// readings. The single-reading peak is still reported.
/// </para>
/// <para>
/// <b>In flight is judged by how it scales, not by a fixed number (#6337).</b> A silo's
/// write path buffers what it has accepted but not yet made durable, and the bound on that
/// buffer is set by the write-ahead log's configuration, not by the file:
/// <c>LatticeOptions.DefaultWalPartitions</c> (8) partitions, each queueing up to
/// <c>LatticeOptions.DefaultWalMaxPendingBatches</c> (16) batches of up to
/// <c>LatticeOptions.DefaultWalMaxBatchEntries</c> (100) entries. With the upsert's 4 KiB
/// lines that is about 50 MiB per silo, and how much of it a run fills depends on how
/// contended the runner is. The probe forces a compacting collection before every reading
/// and the held peak spans two readings, so the rise is real buffering, not garbage or a
/// sampling artefact: on run 47525442576 west-silo-0 held 205.4 MB against a 205.9 MB
/// single-reading peak, 33.9 MB in flight. The former 32 MiB ceiling sat inside that
/// configured bound: over 138 silo readings from 69 runs the 44 on <c>main</c> rose at most
/// 27.5 MB and the 94 on branches with the same import path at most 36.3 MB, six of them
/// over 32 MiB, so the verdict depended on the runner's load rather than on the code.
/// </para>
/// <para>
/// So a process fails in either of two ways. It fails outright when its in-flight rise
/// reaches a quarter of the file - the configured bound on a silo's buffer, which no bounded
/// process can exceed and every recorded one stayed well under. And it fails when its rise
/// both reaches <see cref="InFlightFloorBytes"/> and exceeds <see cref="InFlightScaleFactor"/>
/// times how far its heap rose during the warm-up, which streams the same path with a quarter of the
/// file - 12,800 upsert lines, as many batches as the buffer holds. A bounded process holds
/// about as much in flight for either file; one whose buffering grows with the file holds
/// four times as much. The warm-up's rise is the larger of its growth above its baseline and
/// its in-flight rise, because a warm-up that settles still holding its buffered batches reads
/// almost nothing in flight though its heap rose by the whole buffer. The warm-up's rise is
/// reported beside the import's so that comparison is visible on every run.
/// </para>
/// <para>
/// <b>A silo's scale is also judged with its region's silos (#6725).</b> The warm-up and the
/// import write the same tree, but which silo hosts the grains whose write-ahead log buffers
/// fill is not fixed between them, so a silo can carry little of the warm-up's buffering and
/// most of the import's. On run 49053827756 west-silo-0 held 40.6 MB in flight against an
/// 11.2 MB warm-up rise (3.6x) while west-silo-1 held 7.8 MB against 28.4 MB: the buffering
/// had moved, and across both silos the import held 48.4 MB against the warm-up's 39.6 MB,
/// 1.2x. So a silo over its own ratio passes when the silos of its region together hold at
/// most <see cref="InFlightScaleFactor"/> times what they rose together during the warm-up. A
/// write path whose buffering grows with the file grows on every silo it runs through, so the
/// region's total grows four times as well and still fails; and the outright quarter-of-the-file
/// bound stays per process. The Explorer head is not a silo and is judged on its own.
/// </para>
/// </remarks>
internal static class ImportMemoryBudget
{
    /// <summary>
    /// The in-flight rise below which a process is within budget whatever its warm-up held:
    /// above the 27.5 MB the highest of 44 <c>main</c> readings rose.
    /// </summary>
    public const long InFlightFloorBytes = 32L * 1024 * 1024;

    /// <summary>
    /// How many times the warm-up's rise the import's in-flight rise may reach. A process whose
    /// buffering grows with the file holds four times as much for a four-times-larger file;
    /// a bounded one holds about the same, but how much of the buffer a run fills varies with
    /// runner load: on run 47616643736 west-silo-1 held 40.7 MB against a 19.6 MB warm-up rise,
    /// 2.08x. Three times sits between that recorded bounded ratio and the four times a
    /// file-proportional process holds.
    /// </summary>
    public const int InFlightScaleFactor = 3;

    /// <summary>
    /// How much a process may keep across the warm-up and the measured import together: the
    /// 53 MB of one-time state recorded on CI, with room for run-to-run variance.
    /// </summary>
    public const long KeptCeilingBytes = 64L * 1024 * 1024;

    /// <summary>Every way <paramref name="reading"/> breaks the budget, as assertion messages; empty when it holds.</summary>
    /// <param name="reading">One process's readings across the import.</param>
    /// <param name="mode">The import's mode, for the messages.</param>
    /// <param name="fileBytes">The size of the imported file, in bytes.</param>
    /// <param name="regionSilos">
    /// When <paramref name="reading"/> is a silo's, the readings of every silo in its region,
    /// itself included: a silo over its own scale ratio passes when they together stay within it.
    /// Null, or a list not containing the reading, judges the process on its own.
    /// </param>
    /// <returns>The violations.</returns>
    public static IReadOnlyList<string> Violations(WorkingSetGrowth reading, string mode, long fileBytes, IReadOnlyList<WorkingSetGrowth>? regionSilos = null)
    {
        ArgumentNullException.ThrowIfNull(reading);
        var violations = new List<string>();
        if (reading.LiveInFlight is not { } inFlight || reading.LiveKept is not { } kept)
        {
            violations.Add($"{reading.Process}'s live heap was not read before, during and after the {mode}");
            return violations;
        }

        var heldFile = inFlight >= fileBytes / 4;
        var warmUpRise = WarmUpRise(reading);
        var grewWithFile = inFlight >= InFlightFloorBytes
            && (warmUpRise is not { } rise || inFlight > rise * InFlightScaleFactor);
        var region = grewWithFile && !heldFile ? RegionScale(reading, regionSilos) : null;
        if (region is { } r && r.InFlight <= r.WarmUpRise * InFlightScaleFactor)
        {
            grewWithFile = false;
        }

        if (heldFile || grewWithFile)
        {
            var warmUp = warmUpRise is { } w ? WorkingSetGrowth.Mb(w) : "unread";
            var regionNote = region is { } judged
                ? $"; its region's {regionSilos!.Count} silos together held {WorkingSetGrowth.Mb(judged.InFlight)} against {WorkingSetGrowth.Mb(judged.WarmUpRise)}"
                : string.Empty;
            violations.Add($"{reading.Process}'s live heap peaked {WorkingSetGrowth.Mb(inFlight)} above both its {WorkingSetGrowth.Mb(reading.LiveBaseline ?? 0)} settled baseline and its {WorkingSetGrowth.Mb(reading.LiveAfter ?? 0)} settled heap afterwards while a {mode} of a {WorkingSetGrowth.Mb(fileBytes)} file streamed, against {warmUp} during the quarter-size warm-up (a quarter of the file is {WorkingSetGrowth.Mb(fileBytes / 4)}; at or above {WorkingSetGrowth.Mb(InFlightFloorBytes)} it may not exceed {InFlightScaleFactor}x the warm-up's{regionNote})");
        }

        if (kept >= KeptCeilingBytes)
        {
            violations.Add($"{reading.Process} kept {WorkingSetGrowth.Mb(kept)} of live heap across the warm-up and a {mode} of a {WorkingSetGrowth.Mb(fileBytes)} file, from {WorkingSetGrowth.Mb(reading.WarmUpLiveBaseline ?? reading.LiveBaseline ?? 0)} to {WorkingSetGrowth.Mb(reading.LiveDrained ?? reading.LiveAfter ?? 0)} (ceiling {WorkingSetGrowth.Mb(KeptCeilingBytes)})");
        }

        return violations;
    }

    /// <summary>
    /// How far <paramref name="reading"/>'s held working-set peak rose above its baseline plus
    /// the largest warm-up headroom of its region's silos (#6808), in bytes. A process's own
    /// headroom is how far its warm-up held peak sat above its baseline, so on its own this is
    /// <see cref="WorkingSetGrowth.Growth"/>. A silo is also allowed the headroom of any other
    /// silo of its region, because which silo hosts the write path's buffering is not fixed
    /// between the warm-up and the import (#6725): on run 49486867978 west-silo-0's warm-up held
    /// 126.2 MB above its baseline and west-silo-1's 119.3 MB, and the import's buffering then
    /// moved onto west-silo-1, charging it 103.1 MB above its own warm-up held peak. A process
    /// holding the file still rises the 150 MB the two files differ by above any silo's
    /// warm-up headroom, so it still fails. The Explorer head is not a silo and is judged on
    /// its own.
    /// </summary>
    /// <param name="reading">One process's readings across the import.</param>
    /// <param name="regionSilos">
    /// When <paramref name="reading"/> is a silo's, the readings of every silo in its region,
    /// itself included. Null, or a list not containing the reading, judges the process on its own.
    /// </param>
    /// <returns>The working-set growth the ceiling is judged against.</returns>
    public static long ChargedWorkingSetGrowth(WorkingSetGrowth reading, IReadOnlyList<WorkingSetGrowth>? regionSilos = null)
    {
        ArgumentNullException.ThrowIfNull(reading);
        if (regionSilos is null || !regionSilos.Contains(reading))
        {
            return reading.Growth;
        }

        long headroom = 0;
        foreach (var silo in regionSilos)
        {
            headroom = Math.Max(headroom, WarmUpWorkingSetHeadroom(silo));
        }

        return Math.Max(0, (reading.HeldPeak ?? reading.Peak) - (reading.Baseline + headroom));
    }

    /// <summary>How far a process's warm-up held working-set peak sat above its baseline, never below zero.</summary>
    private static long WarmUpWorkingSetHeadroom(WorkingSetGrowth reading) =>
        reading.WarmUpPeak is { } peak ? Math.Max(0, peak - reading.Baseline) : 0;

    /// <summary>
    /// The in-flight rise and warm-up rise of <paramref name="regionSilos"/> summed, or null when
    /// the reading is not one of them or any silo's import or warm-up was not read.
    /// </summary>
    private static (long InFlight, long WarmUpRise)? RegionScale(WorkingSetGrowth reading, IReadOnlyList<WorkingSetGrowth>? regionSilos)
    {
        if (regionSilos is null || !regionSilos.Contains(reading))
        {
            return null;
        }

        long inFlight = 0, warmUpRise = 0;
        foreach (var silo in regionSilos)
        {
            if (silo.LiveInFlight is not { } siloInFlight || WarmUpRise(silo) is not { } siloRise)
            {
                return null;
            }

            inFlight += siloInFlight;
            warmUpRise += siloRise;
        }

        return (inFlight, warmUpRise);
    }

    /// <summary>
    /// How far the process's live heap rose during the warm-up: the larger of its rise above
    /// its baseline and its in-flight rise. The in-flight rise alone subtracts the heap the
    /// warm-up settled to, so a warm-up whose buffered batches were still held when it settled
    /// reads as holding nothing in flight: on run 47539922123 west-silo-1's warm-up rose
    /// 33.2 MB and settled with all of it, reading 0.0 MB in flight.
    /// </summary>
    private static long? WarmUpRise(WorkingSetGrowth reading) =>
        (reading.WarmUpLiveGrowth, reading.WarmUpLiveInFlight) switch
        {
            ({ } growth, { } inFlight) => Math.Max(growth, inFlight),
            ({ } growth, null) => growth,
            (null, { } inFlight) => inFlight,
            _ => null,
        };
}
