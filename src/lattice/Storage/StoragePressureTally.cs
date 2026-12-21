using System.Diagnostics;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice;

/// <summary>
/// The lock-free storage pressure tallies of one <see cref="StorageTargetKey"/>
/// - one storage account - in this process (epic #6907, item #6909). One
/// instance per target, owned by <see cref="StoragePressureRecorder"/>; a seam
/// resolves it once and records into it on every call.
/// <para>
/// Every figure is a monotonic count read by a consumer as a delta between two
/// <see cref="Read"/> samples, exactly as the replay governor reads
/// <see cref="ReplayStoragePressure"/>:
/// </para>
/// <list type="bullet">
/// <item><description>calls, stalls and failures per <see cref="StorageCallKind"/>,
/// where a stall is a call that took at least
/// <see cref="StoragePressureRecorder.StallThreshold"/>;</description></item>
/// <item><description>throttle and unavailability retries (408, 429, 500, 502,
/// 503, 504) the storage provider made, whose ratio to the request count is the
/// throttle ratio;</description></item>
/// <item><description>the latency of successful
/// <see cref="StorageCallKind.Foreground"/> calls, in the quarter-octave buckets
/// of <see cref="ReplayStoragePressure.BucketOf"/>.</description></item>
/// </list>
/// <para>
/// Recording is a handful of interlocked increments and allocates nothing.
/// </para>
/// </summary>
internal sealed class StoragePressureTally
{
    private const int KindCount = 3;
    private const int CallsOffset = 0;
    private const int StallsOffset = 1;
    private const int FailuresOffset = 2;
    private const int FiguresPerKind = 3;

    // [kind * FiguresPerKind + figure]; one array so a read copies it in one pass.
    private readonly long[] _figures = new long[KindCount * FiguresPerKind];
    private readonly long[] _foregroundLatency = new long[ReplayStoragePressure.LatencyBuckets];
    private long _foregroundLatencySamples;
    private long _throttleRetries;

    /// <summary>Creates the tallies of <paramref name="target"/>.</summary>
    /// <param name="target">The storage target the tallies belong to; must not be empty.</param>
    internal StoragePressureTally(StorageTargetKey target)
    {
        if (target.IsEmpty)
        {
            throw new ArgumentException("A storage pressure tally needs a target.", nameof(target));
        }

        Target = target;
    }

    /// <summary>The storage target these tallies belong to.</summary>
    public StorageTargetKey Target { get; }

    /// <summary>
    /// Records one completed storage call of <paramref name="kind"/> that took
    /// <paramref name="elapsedTicks"/> <see cref="Stopwatch"/> ticks. A call at
    /// or above <see cref="StoragePressureRecorder.StallThreshold"/> is also a
    /// stall; a successful <see cref="StorageCallKind.Foreground"/> call is also
    /// bucketed by latency.
    /// </summary>
    /// <param name="kind">The class of call.</param>
    /// <param name="elapsedTicks">How long the call took, in <see cref="Stopwatch"/> ticks.</param>
    /// <param name="failed">Whether the call failed on storage. Cancellation by the caller is not a failure.</param>
    public void Record(StorageCallKind kind, long elapsedTicks, bool failed)
    {
        var slot = (int)kind;
        if ((uint)slot >= KindCount)
        {
            throw new ArgumentOutOfRangeException(nameof(kind), kind, "Unknown storage call kind.");
        }

        var figures = _figures;
        var at = slot * FiguresPerKind;
        Interlocked.Increment(ref figures[at + CallsOffset]);
        if (elapsedTicks >= StoragePressureRecorder.StallThresholdTicks)
        {
            Interlocked.Increment(ref figures[at + StallsOffset]);
        }

        if (failed)
        {
            Interlocked.Increment(ref figures[at + FailuresOffset]);
        }
        else if (kind == StorageCallKind.Foreground)
        {
            Interlocked.Increment(ref _foregroundLatency[ReplayStoragePressure.BucketOf(elapsedTicks)]);
            Interlocked.Increment(ref _foregroundLatencySamples);
        }
    }

    /// <summary>
    /// Records one storage call of <paramref name="kind"/> that started at
    /// <see cref="Stopwatch"/> timestamp <paramref name="startedTimestamp"/> and
    /// completed now; see <see cref="Record"/>.
    /// </summary>
    /// <param name="kind">The class of call.</param>
    /// <param name="startedTimestamp">The <see cref="Stopwatch.GetTimestamp"/> taken as the call was issued.</param>
    /// <param name="failed">Whether the call failed on storage.</param>
    public void RecordSince(StorageCallKind kind, long startedTimestamp, bool failed) =>
        Record(kind, Stopwatch.GetTimestamp() - startedTimestamp, failed);

    /// <summary>
    /// Reports one retry the storage provider made, with the HTTP status that
    /// caused it (0 for a transport failure). Only throttling and server-side
    /// unavailability count; see <see cref="ReplayStoragePressure.IsPressureStatus"/>.
    /// </summary>
    /// <param name="status">The HTTP status of the attempt that was retried.</param>
    public void NoteRetry(int status)
    {
        if (ReplayStoragePressure.IsPressureStatus(status))
        {
            Interlocked.Increment(ref _throttleRetries);
        }
    }

    /// <summary>Reads the cumulative tallies.</summary>
    public StoragePressureSample Read()
    {
        var figures = new long[_figures.Length];
        for (var i = 0; i < figures.Length; i++)
        {
            figures[i] = Volatile.Read(ref _figures[i]);
        }

        var buckets = new long[_foregroundLatency.Length];
        for (var i = 0; i < buckets.Length; i++)
        {
            buckets[i] = Volatile.Read(ref _foregroundLatency[i]);
        }

        return new StoragePressureSample(
            Target,
            figures,
            Volatile.Read(ref _throttleRetries),
            Volatile.Read(ref _foregroundLatencySamples),
            buckets);
    }

    /// <summary>
    /// Reads the counters estate load shedding judges a window by (epic #6907,
    /// item #6911) without allocating, unlike <see cref="Read"/>, so an
    /// evaluator ticking on an idle silo costs nothing.
    /// </summary>
    internal StoragePressureCounters ReadCounters()
    {
        var figures = _figures;
        return new StoragePressureCounters(
            Volatile.Read(ref figures[CallsIndex(StorageCallKind.Request)]),
            Volatile.Read(ref _throttleRetries),
            Volatile.Read(ref figures[StallsIndex(StorageCallKind.Request)])
                + Volatile.Read(ref figures[StallsIndex(StorageCallKind.Foreground)])
                + Volatile.Read(ref figures[StallsIndex(StorageCallKind.Background)]),
            Volatile.Read(ref figures[FailuresIndex(StorageCallKind.Background)]));
    }

    /// <summary>The index of <paramref name="kind"/>'s call count in a figure array.</summary>
    internal static int CallsIndex(StorageCallKind kind) => (int)kind * FiguresPerKind + CallsOffset;

    /// <summary>The index of <paramref name="kind"/>'s stall count in a figure array.</summary>
    internal static int StallsIndex(StorageCallKind kind) => (int)kind * FiguresPerKind + StallsOffset;

    /// <summary>The index of <paramref name="kind"/>'s failure count in a figure array.</summary>
    internal static int FailuresIndex(StorageCallKind kind) => (int)kind * FiguresPerKind + FailuresOffset;
}
