using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;

namespace Orleans.Lattice;

/// <summary>
/// Benchmark-only diagnostic for awaits that run long or never complete. Set
/// <c>LATTICE_BENCH_AWAIT_DIAG_MS</c> to a positive threshold in milliseconds in the
/// silo environment and every instrumented await that takes at least that long
/// emits one <c>[await-diag] state=done</c> line on stdout, while awaits still
/// outstanding past the threshold are summarised per region on a periodic
/// <c>[await-diag] state=pending</c> line - which is what makes an await that never
/// resumes visible at all.
/// </summary>
/// <remarks>
/// <para>
/// Read once at type initialisation, exactly as <c>LATTICE_BENCH_TRACE_PERSIST</c>
/// is: unset, zero, or unparseable disables it, and a disabled
/// <see cref="Begin"/> returns a default scope without touching the clock, a
/// collection or the allocator, so production and the unit-test harness pay one
/// static read per instrumented site.
/// </para>
/// <para>
/// Output is bounded: completed-await lines are capped per region per second and
/// the excess is folded into the next pending summary as a suppressed count, so a
/// convoy of thousands of slow point writes cannot flood the log.
/// </para>
/// </remarks>
internal static class AwaitDiagnostics
{
    /// <summary>The environment variable holding the threshold in milliseconds.</summary>
    internal const string ThresholdVariable = "LATTICE_BENCH_AWAIT_DIAG_MS";

    /// <summary>Completed-await lines emitted per region per second before suppression.</summary>
    internal const int DoneLinesPerRegionPerSecond = 20;

    /// <summary>Event lines (<see cref="Event"/>) emitted per region per second before suppression.</summary>
    internal const int EventLinesPerRegionPerSecond = 200;

    /// <summary>
    /// Watchdog periods between census reports (issue #6166). A census line carries a
    /// cumulative count, so reporting every period only repeated it; at the default
    /// five-second period this reports every thirty seconds.
    /// </summary>
    internal const int CensusEveryPeriods = 6;

    private static int _periodsSinceCensus;

    private static readonly ConcurrentDictionary<long, Pending> InFlight = new();
    private static readonly ConcurrentDictionary<string, RegionStats> Regions = new(StringComparer.Ordinal);
    private static readonly ConcurrentDictionary<string, long[]> Census = new(StringComparer.Ordinal);
    private static long _nextId;
    private static Timer? _watchdog;

    /// <summary>The configured threshold, or 0 when the diagnostic is disabled.</summary>
    internal static readonly long ThresholdMs = ParseThresholdMs(Environment.GetEnvironmentVariable(ThresholdVariable));

    /// <summary>Whether the diagnostic is enabled for this process.</summary>
    internal static bool Enabled => ThresholdMs > 0;

    /// <summary>
    /// Bench-only observer of every timed region's begin (<see langword="true"/>) and end
    /// (<see langword="false"/>), called with the region and the grain on the caller's thread.
    /// It lets a harness interleave its own events, such as grain-state writes, with the
    /// regions they belong to (<c>benchmark/split-write-budget</c>). Read only once the
    /// diagnostic is enabled, so a disabled process never touches it.
    /// </summary>
    internal static Action<string, string, bool>? RegionObserver;

    /// <summary>Parses a threshold value; anything but a positive integer disables the diagnostic.</summary>
    internal static long ParseThresholdMs(string? value) =>
        long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var ms) && ms > 0 ? ms : 0;

    /// <summary>
    /// Starts timing an await. Dispose the returned scope when the await completes.
    /// </summary>
    internal static Scope Begin(string region, GrainId grain, string? detail = null)
    {
        if (!Enabled)
            return default;

        EnsureWatchdog();
        var id = Interlocked.Increment(ref _nextId);
        var pending = new Pending(region, grain.ToString(), detail, Stopwatch.GetTimestamp());
        InFlight[id] = pending;
        RegionObserver?.Invoke(region, pending.Grain, true);
        return new Scope(id);
    }

    /// <summary>
    /// Writes one <c>state=event</c> line for <paramref name="grain"/> under <paramref name="region"/>
    /// whatever its duration, so a benchmark can join one grain's events across its
    /// activations (a deferred drive, a deactivation, the next activation's replay), which
    /// may run on different silos; the line carries a UTC timestamp to order them. At most
    /// <see cref="EventLinesPerRegionPerSecond"/> per region per second; the excess is folded
    /// into the next pending summary as a suppressed count. A no-op when the diagnostic is
    /// disabled. Pass a constant region: it is the key.
    /// </summary>
    internal static void Event(string region, GrainId grain, string? detail)
    {
        if (!Enabled)
            return;

        EnsureWatchdog();
        var stats = Regions.GetOrAdd(string.Concat("event.", region), static _ => new RegionStats(EventLinesPerRegionPerSecond));
        if (stats.TryAdmitDoneLine(0))
            Write(FormatLine("event", region, 0, grain.ToString(), string.Create(CultureInfo.InvariantCulture, $"utc={DateTime.UtcNow:O} {detail}")));
    }

    /// <summary>Times one task under <paramref name="region"/>; returns the task unchanged when disabled.</summary>
    internal static Task<T> Time<T>(Task<T> task, string region, GrainId grain, string? detail = null)
    {
        if (!Enabled || task.IsCompleted)
            return task;

        return TimeSlowAsync(task, region, grain, detail);
    }

    /// <summary>
    /// Counts one occurrence of <paramref name="name"/>, whatever its duration; the watchdog
    /// reports every name's cumulative count on a <c>state=census</c> line each period, so a
    /// decision that never runs long is visible too. A no-op when the diagnostic is disabled.
    /// Pass a constant: the name is the key.
    /// </summary>
    internal static void Count(string name)
    {
        if (!Enabled)
            return;

        EnsureWatchdog();
        Interlocked.Increment(ref Census.GetOrAdd(name, static _ => NewCensusCell())[0]);
    }

    /// <summary>
    /// Adds <paramref name="amount"/> to <paramref name="name"/>'s census total, reported as
    /// <see cref="Count"/>'s are; paired with a <see cref="Count"/> it gives a mean. A no-op
    /// when the diagnostic is disabled. Pass a constant: the name is the key.
    /// </summary>
    internal static void Add(string name, long amount)
    {
        if (!Enabled)
            return;

        EnsureWatchdog();
        Interlocked.Add(ref Census.GetOrAdd(name, static _ => NewCensusCell())[0], amount);
    }

    /// <summary>
    /// Counts one timed span under <paramref name="countName"/> and adds its elapsed
    /// microseconds since <paramref name="started"/> (a stopwatch timestamp) under
    /// <paramref name="microsecondsName"/>, so the census gives the span's mean; a span of a
    /// second or more is also counted under <paramref name="slowName"/> when one is given.
    /// A no-op when the diagnostic is disabled or <paramref name="started"/> is 0. Pass
    /// constants: the names are the keys.
    /// </summary>
    internal static void Elapsed(string countName, string microsecondsName, long started, string? slowName = null)
    {
        if (!Enabled || started == 0)
            return;

        var elapsed = Stopwatch.GetElapsedTime(started);
        Count(countName);
        Add(microsecondsName, (long)elapsed.TotalMicroseconds);
        if (slowName is not null && elapsed.TotalSeconds >= 1)
            Count(slowName);
    }

    /// <summary>
    /// Closes one phase of a sequence of consecutive timed phases: adds the microseconds since
    /// <paramref name="start"/> (a stopwatch timestamp) to <paramref name="name"/>'s census total
    /// and returns now, which starts the next phase. A no-op returning 0 when
    /// <paramref name="start"/> is 0, so a sequence begun with <see cref="StartedAt"/> while the
    /// diagnostic is disabled never touches the clock (#6166). Pass a constant: the name is the key.
    /// </summary>
    internal static long MarkPhaseMicroseconds(string name, long start)
    {
        if (start == 0L)
            return 0L;

        var now = Stopwatch.GetTimestamp();
        Add(name, (long)Stopwatch.GetElapsedTime(start, now).TotalMicroseconds);
        return now;
    }

    /// <summary>
    /// <see cref="MarkPhaseMicroseconds"/> for a phase accumulated in whole milliseconds.
    /// </summary>
    internal static long MarkPhaseMilliseconds(string name, long start)
    {
        if (start == 0L)
            return 0L;

        var now = Stopwatch.GetTimestamp();
        Add(name, (long)Stopwatch.GetElapsedTime(start, now).TotalMilliseconds);
        return now;
    }

    /// <summary>A stopwatch timestamp when the diagnostic is enabled, otherwise 0, for <see cref="Elapsed"/>.</summary>
    internal static long StartedAt() => Enabled ? Stopwatch.GetTimestamp() : 0;

    private static Action<long, Action<string>>? _snapshot;

    /// <summary>
    /// Registers a point-in-time snapshot the watchdog writes each period after the census:
    /// it is passed the period's timestamp and the line writer. The first registration wins;
    /// a no-op when the diagnostic is disabled.
    /// </summary>
    internal static void RegisterSnapshot(Action<long, Action<string>> snapshot)
    {
        if (!Enabled)
            return;

        EnsureWatchdog();
        Interlocked.CompareExchange(ref _snapshot, snapshot, null);
    }

    private static async Task<T> TimeSlowAsync<T>(Task<T> task, string region, GrainId grain, string? detail)
    {
        using var scope = Begin(region, grain, detail);
        return await task;
    }

    /// <summary>Formats one diagnostic line. Exposed for tests.</summary>
    internal static string FormatLine(string state, string region, double ms, string? grain, string? detail) =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"[await-diag] state={state} region={region} ms={ms:F0} grain={grain ?? "-"}{(string.IsNullOrEmpty(detail) ? string.Empty : " " + detail)}");

    private static void Complete(long id)
    {
        if (!InFlight.TryRemove(id, out var pending))
            return;

        RegionObserver?.Invoke(pending.Region, pending.Grain, false);
        var ms = Stopwatch.GetElapsedTime(pending.Started).TotalMilliseconds;
        if (ms < ThresholdMs)
            return;

        var stats = Regions.GetOrAdd(pending.Region, static _ => new RegionStats());
        if (stats.TryAdmitDoneLine(ms))
            Write(FormatLine("done", pending.Region, ms, pending.Grain, pending.Detail));
    }

    private static void EnsureWatchdog()
    {
        if (Volatile.Read(ref _watchdog) is not null)
            return;

        var period = TimeSpan.FromMilliseconds(Math.Max(ThresholdMs, 5_000));
        var timer = new Timer(static _ => ReportPending(), null, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        if (Interlocked.CompareExchange(ref _watchdog, timer, null) is null)
            timer.Change(period, period);
        else
            timer.Dispose();
    }

    private static void ReportPending()
    {
        try
        {
            var now = Stopwatch.GetTimestamp();
            var byRegion = new Dictionary<string, (int Count, double OldestMs, Pending Oldest)>(StringComparer.Ordinal);
            foreach (var pending in InFlight.Values)
            {
                var ms = Stopwatch.GetElapsedTime(pending.Started, now).TotalMilliseconds;
                if (ms < ThresholdMs)
                    continue;

                if (byRegion.TryGetValue(pending.Region, out var agg))
                {
                    byRegion[pending.Region] = ms > agg.OldestMs
                        ? (agg.Count + 1, ms, pending)
                        : (agg.Count + 1, agg.OldestMs, agg.Oldest);
                }
                else
                {
                    byRegion[pending.Region] = (1, ms, pending);
                }
            }

            foreach (var (region, agg) in byRegion)
            {
                Write(FormatLine(
                    "pending",
                    region,
                    agg.OldestMs,
                    agg.Oldest.Grain,
                    string.Create(CultureInfo.InvariantCulture, $"count={agg.Count} oldestDetail=[{agg.Oldest.Detail}]")));
            }

            foreach (var (region, stats) in Regions)
            {
                var (suppressed, maxMs) = stats.DrainSuppressed();
                if (suppressed > 0)
                {
                    Write(FormatLine(
                        "suppressed",
                        region,
                        maxMs,
                        null,
                        string.Create(CultureInfo.InvariantCulture, $"count={suppressed}")));
                }
            }

            if (++_periodsSinceCensus >= CensusEveryPeriods)
            {
                _periodsSinceCensus = 0;
                WriteChangedCensus(Census, Write);
            }

            Volatile.Read(ref _snapshot)?.Invoke(now, Write);
        }
        catch
        {
            // A diagnostic must never fault the timer thread.
        }
    }

    /// <summary>A census cell: the cumulative count, then the count last reported (-1 before the first).</summary>
    internal static long[] NewCensusCell() => [0, -1];

    /// <summary>
    /// Writes a census line for each name whose cumulative count changed since its last
    /// line (issue #6166). The latest line per name still carries its total, so a reader
    /// that keeps the last line per name sees the same figures, while names that stopped
    /// moving - most of them once a phase ends - stop costing a line every report.
    /// </summary>
    internal static void WriteChangedCensus(IEnumerable<KeyValuePair<string, long[]>> census, Action<string> write)
    {
        foreach (var (name, cell) in census)
        {
            var count = Interlocked.Read(ref cell[0]);
            if (count == cell[1])
                continue;

            cell[1] = count;
            write(FormatLine("census", name, 0, null, string.Create(CultureInfo.InvariantCulture, $"count={count}")));
        }
    }

    private static void Write(string line)
    {
        try
        {
            Console.Out.WriteLine(line);
        }
        catch
        {
            // Losing a diagnostic line is a bounded loss.
        }
    }

    /// <summary>A timing scope returned by <see cref="Begin"/>.</summary>
    internal readonly struct Scope : IDisposable
    {
        private readonly long _id;

        internal Scope(long id) => _id = id;

        /// <inheritdoc />
        public void Dispose()
        {
            if (_id != 0)
                Complete(_id);
        }
    }

    private sealed record Pending(string Region, string Grain, string? Detail, long Started);

    private sealed class RegionStats(int linesPerSecond = DoneLinesPerRegionPerSecond)
    {
        private readonly object _gate = new();
        private long _windowSecond = -1;
        private int _emittedInWindow;
        private long _suppressed;
        private double _suppressedMaxMs;

        public bool TryAdmitDoneLine(double ms)
        {
            var second = Environment.TickCount64 / 1000;
            lock (_gate)
            {
                if (second != _windowSecond)
                {
                    _windowSecond = second;
                    _emittedInWindow = 0;
                }

                if (_emittedInWindow < linesPerSecond)
                {
                    _emittedInWindow++;
                    return true;
                }

                _suppressed++;
                if (ms > _suppressedMaxMs)
                    _suppressedMaxMs = ms;
                return false;
            }
        }

        public (long Count, double MaxMs) DrainSuppressed()
        {
            lock (_gate)
            {
                var result = (_suppressed, _suppressedMaxMs);
                _suppressed = 0;
                _suppressedMaxMs = 0;
                return result;
            }
        }
    }
}
