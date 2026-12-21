using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice;

/// <summary>
/// The cumulative storage pressure tallies of one storage target at one
/// instant (epic #6907, item #6909), as read by
/// <see cref="StoragePressureTally.Read"/>. A consumer compares two samples of
/// the same target and reads the deltas. The <see langword="default"/> sample
/// reads zero everywhere.
/// </summary>
internal readonly struct StoragePressureSample
{
    private readonly long[]? _figures;
    private readonly long[]? _foregroundLatency;

    /// <summary>Creates a sample.</summary>
    /// <param name="target">The storage target sampled.</param>
    /// <param name="figures">Calls, stalls and failures per kind, indexed as <see cref="StoragePressureTally"/> lays them out.</param>
    /// <param name="throttleRetries">Throttle and unavailability retries.</param>
    /// <param name="foregroundLatencySamples">Successful foreground calls bucketed by latency.</param>
    /// <param name="foregroundLatency">Successful foreground calls per latency bucket.</param>
    internal StoragePressureSample(
        StorageTargetKey target,
        long[] figures,
        long throttleRetries,
        long foregroundLatencySamples,
        long[] foregroundLatency)
    {
        Target = target;
        _figures = figures;
        ThrottleRetries = throttleRetries;
        ForegroundLatencySamples = foregroundLatencySamples;
        _foregroundLatency = foregroundLatency;
    }

    /// <summary>The storage target sampled.</summary>
    public StorageTargetKey Target { get; }

    /// <summary>
    /// Storage requests issued: <see cref="StorageCallKind.Request"/> calls, the
    /// denominator of the throttle ratio.
    /// </summary>
    public long Requests => Calls(StorageCallKind.Request);

    /// <summary>Throttle and unavailability retries (408, 429, 500, 502, 503, 504) the provider made.</summary>
    public long ThrottleRetries { get; }

    /// <summary>Stalls of every kind: calls that took at least the stall threshold.</summary>
    public long TotalStalls =>
        Stalls(StorageCallKind.Request) + Stalls(StorageCallKind.Foreground) + Stalls(StorageCallKind.Background);

    /// <summary>Successful <see cref="StorageCallKind.Foreground"/> calls bucketed by latency.</summary>
    public long ForegroundLatencySamples { get; }

    /// <summary>
    /// Successful <see cref="StorageCallKind.Foreground"/> calls per latency
    /// bucket (<see cref="ReplayStoragePressure.BucketOf"/>), or an empty array
    /// for the <see langword="default"/> sample.
    /// </summary>
    public ReadOnlySpan<long> ForegroundLatencyBuckets => _foregroundLatency;

    /// <summary>Calls of <paramref name="kind"/> recorded.</summary>
    /// <param name="kind">The class of call.</param>
    public long Calls(StorageCallKind kind) => Figure(StoragePressureTally.CallsIndex(kind));

    /// <summary>Calls of <paramref name="kind"/> that took at least the stall threshold.</summary>
    /// <param name="kind">The class of call.</param>
    public long Stalls(StorageCallKind kind) => Figure(StoragePressureTally.StallsIndex(kind));

    /// <summary>Calls of <paramref name="kind"/> that failed on storage.</summary>
    /// <param name="kind">The class of call.</param>
    public long Failures(StorageCallKind kind) => Figure(StoragePressureTally.FailuresIndex(kind));

    /// <summary>
    /// The upper bound, in milliseconds, of the latency bucket holding the 99th
    /// percentile of the successful foreground calls between
    /// <paramref name="earlier"/> and this sample, or <see langword="null"/>
    /// when none completed between them.
    /// </summary>
    /// <param name="earlier">An earlier sample of the same target.</param>
    public double? ForegroundP99MillisecondsSince(StoragePressureSample earlier) =>
        _foregroundLatency is null
            ? null
            : ReplayStoragePressure.P99UpperBoundMilliseconds(
                ForegroundLatencySamples - earlier.ForegroundLatencySamples,
                _foregroundLatency,
                earlier._foregroundLatency);

    private long Figure(int index) =>
        _figures is { } figures && (uint)index < (uint)figures.Length ? figures[index] : 0;
}
