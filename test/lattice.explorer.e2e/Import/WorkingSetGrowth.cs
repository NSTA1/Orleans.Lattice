using System.Globalization;
using System.Text;

namespace Orleans.Lattice.Explorer.EndToEnd.Tests.Import;

/// <summary>
/// One process's memory across an import, read two ways (#5475). The live heap is what the
/// process references, read straight after a forced full compacting collection, so it does
/// not depend on when the garbage collector last ran; it is what the proof gates on. The
/// working set is what the operating system sees, and also carries whatever the server
/// collector keeps committed for its allocation budgets; it is reported, and bounded through
/// the net working set (<see cref="NetGrowth"/>), which leaves that commit out (#6808).
/// </summary>
/// <param name="Process">The process's name in the estate.</param>
/// <param name="Baseline">Its working set before the import, once its memory was settled, in bytes.</param>
/// <param name="Peak">The largest working set sampled while the import ran, in bytes.</param>
/// <param name="Samples">How many working-set samples were taken.</param>
internal sealed record WorkingSetGrowth(string Process, long Baseline, long Peak, int Samples)
{
    /// <summary>
    /// How far the working set rose above the larger of <see cref="Baseline"/> and
    /// <see cref="WarmUpPeak"/>, in bytes. The warm-up took the same path with a quarter of the
    /// file, so a working set the collector returned between the warm-up and the baseline is
    /// not growth the larger file caused.
    /// </summary>
    public long Growth => Math.Max(0, (HeldPeak ?? Peak) - Math.Max(Baseline, WarmUpPeak ?? Baseline));

    /// <summary>
    /// The highest working set held across <see cref="WorkingSetSampler.HeldWindow"/> consecutive
    /// samples while the import ran, never below <see cref="Baseline"/>, in bytes, or
    /// <see langword="null"/> when it was not computed. <see cref="Growth"/> is charged from it
    /// rather than from the single-sample <see cref="Peak"/>, so a collector commit caught by one
    /// sample is reported but not charged (#6685). At or below <see cref="Peak"/>.
    /// </summary>
    public long? HeldPeak { get; init; }

    /// <summary>The held working-set peak (<see cref="HeldPeak"/>) the same process reached during the warm-up import, or <see langword="null"/>.</summary>
    public long? WarmUpPeak { get; init; }

    /// <summary>
    /// The net working set (<see cref="WorkingSetSampler.NetWorkingSet"/>) the settling
    /// collection before the import read, in bytes; <see langword="null"/> when it was not read.
    /// </summary>
    public long? NetBaseline { get; init; }

    /// <summary>The largest net working set a forced-collection reading found while the import ran, in bytes.</summary>
    public long? NetPeak { get; init; }

    /// <summary>
    /// The highest net working set held across two consecutive forced-collection readings while
    /// the import ran, never below <see cref="NetBaseline"/>, in bytes; <see langword="null"/>
    /// when it was not computed. At or below <see cref="NetPeak"/>.
    /// </summary>
    public long? NetHeldPeak { get; init; }

    /// <summary>
    /// How far the net working set's held peak rose above <see cref="NetBaseline"/>, in bytes,
    /// or <see langword="null"/> without both (#6808). It is the working set less the memory the
    /// collector holds committed but does not reference, so a process holding the file - on the
    /// managed heap or off it - is charged in full, and the server collector re-committing the
    /// allocation budgets the settling collection returned is not charged at all.
    /// </summary>
    public long? NetGrowth => NetBaseline is { } baseline && NetHeldPeak is { } held ? Math.Max(0, held - baseline) : null;

    /// <summary>The live managed heap before the import, after its memory was settled, in bytes.</summary>
    public long? LiveBaseline { get; init; }

    /// <summary>The largest live managed heap a forced collection found while the import ran, in bytes.</summary>
    public long? LivePeak { get; init; }

    /// <summary>
    /// The highest live heap held across two consecutive forced-collection readings while the
    /// import ran, never below <see cref="LiveBaseline"/>, in bytes (#6337); <see langword="null"/>
    /// when it was not computed. At or below <see cref="LivePeak"/>.
    /// </summary>
    public long? LiveHeldPeak { get; init; }

    /// <summary>How many forced-collection readings of the live heap were taken while the import ran.</summary>
    public int LiveSamples { get; init; }

    /// <summary>The live managed heap once the import had finished and its memory was settled, in bytes.</summary>
    public long? LiveAfter { get; init; }

    /// <summary>
    /// The lowest live heap read once the import had finished, after the process was settled
    /// further while it was still over what it may keep, in bytes; <see langword="null"/> when
    /// it was not read. At or below <see cref="LiveAfter"/>.
    /// </summary>
    public long? LiveDrained { get; init; }

    /// <summary>The working set once the import had finished and its memory was settled, in bytes.</summary>
    public long? SettledAfter { get; init; }

    /// <summary>The live-heap growth the same process showed during the warm-up import, in bytes.</summary>
    public long? WarmUpLiveGrowth { get; init; }

    /// <summary>The settled live heap the same process had before the warm-up import, in bytes.</summary>
    public long? WarmUpLiveBaseline { get; init; }

    /// <summary>
    /// How far the same process's live heap rose in flight during the quarter-size warm-up
    /// import, in bytes: the measured import's in-flight rise is judged against it (#6337).
    /// </summary>
    public long? WarmUpLiveInFlight { get; init; }

    /// <summary>The process's garbage-collector configuration, as its probe reported it.</summary>
    public string? Collector { get; init; }

    /// <summary>
    /// How far the live heap rose above <see cref="LiveBaseline"/> at any forced collection
    /// during the import or once it settled, in bytes; <see langword="null"/> without a live reading.
    /// </summary>
    public long? LiveGrowth => LiveBaseline is { } baseline && (LivePeak ?? LiveAfter) is not null
        ? Math.Max(0, Math.Max(LivePeak ?? 0, LiveAfter ?? 0) - baseline)
        : null;

    /// <summary>
    /// How far the live heap's held peak (<see cref="LiveHeldPeak"/>, or <see cref="LivePeak"/>
    /// without it) rose above both <see cref="LiveBaseline"/> and <see cref="LiveAfter"/>, in
    /// bytes: what the process held only while the import streamed. <see langword="null"/>
    /// without all three readings.
    /// </summary>
    public long? LiveInFlight => LiveBaseline is { } baseline && (LiveHeldPeak ?? LivePeak) is { } peak && LiveAfter is { } after
        ? Math.Max(0, peak - Math.Max(baseline, after))
        : null;

    /// <summary>
    /// How far the drained live heap after the import (<see cref="LiveDrained"/>, or
    /// <see cref="LiveAfter"/> without it) is above the settled live heap before the warm-up (or
    /// before the import, without a warm-up), in bytes: what the warm-up and the import together
    /// left behind. <see langword="null"/> without those readings.
    /// </summary>
    public long? LiveKept => (WarmUpLiveBaseline ?? LiveBaseline) is { } before && (LiveDrained ?? LiveAfter) is { } after
        ? Math.Max(0, after - before)
        : null;

    /// <summary>A markdown table of <paramref name="readings"/> for a job summary or a PR body.</summary>
    /// <param name="title">The table's heading.</param>
    /// <param name="fileBytes">The size of the imported file, in bytes.</param>
    /// <param name="readings">The readings.</param>
    /// <returns>The table.</returns>
    public static string ToMarkdown(string title, long fileBytes, IReadOnlyList<WorkingSetGrowth> readings)
    {
        var text = new StringBuilder();
        text.AppendLine(CultureInfo.InvariantCulture, $"### {title} ({Mb(fileBytes)} file)");
        text.AppendLine();
        text.AppendLine("| Process | Live heap baseline | Live heap peak | Live heap held peak | Live heap settled | Live heap drained | Live growth | Live in flight | Warm-up live in flight | Warm-up live baseline | Kept across both imports | Warm-up live growth | Working set baseline | Warm-up working set held peak | Working set peak | Working set held peak | Working set growth | Working set settled | Net working set baseline | Net working set peak | Net working set held peak | Net working set growth | Samples (live / working set) | Collector |");
        text.AppendLine("|---|" + string.Concat(Enumerable.Repeat("---:|", 21)) + "---|---|");
        foreach (var reading in readings)
        {
            text.AppendLine(CultureInfo.InvariantCulture,
                $"| {reading.Process} | {Mb(reading.LiveBaseline)} | {Mb(reading.LivePeak)} | {Mb(reading.LiveHeldPeak)} | {Mb(reading.LiveAfter)} | {Mb(reading.LiveDrained)} | {Mb(reading.LiveGrowth)} | {Mb(reading.LiveInFlight)} | {Mb(reading.WarmUpLiveInFlight)} | {Mb(reading.WarmUpLiveBaseline)} | {Mb(reading.LiveKept)} | {Mb(reading.WarmUpLiveGrowth)} | {Mb(reading.Baseline)} | {Mb(reading.WarmUpPeak)} | {Mb(reading.Peak)} | {Mb(reading.HeldPeak)} | {Mb(reading.Growth)} | {Mb(reading.SettledAfter)} | {Mb(reading.NetBaseline)} | {Mb(reading.NetPeak)} | {Mb(reading.NetHeldPeak)} | {Mb(reading.NetGrowth)} | {reading.LiveSamples} / {reading.Samples} | {reading.Collector ?? "-"} |");
        }

        return text.ToString();
    }

    /// <summary>Formats <paramref name="bytes"/> in mebibytes with one decimal.</summary>
    /// <param name="bytes">The byte count.</param>
    /// <returns>The text, such as <c>12.3 MB</c>.</returns>
    public static string Mb(long bytes) => string.Create(CultureInfo.InvariantCulture, $"{bytes / (1024.0 * 1024.0):0.0} MB");

    private static string Mb(long? bytes) => bytes is { } value ? Mb(value) : "-";
}
