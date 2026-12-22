using System.Collections.Concurrent;
using System.Diagnostics;
using Orleans.Lattice.BPlusTree.Grains;

namespace Orleans.Lattice;

/// <summary>
/// The process-wide, per-target storage pressure recorder that estate load
/// shedding judges each storage account by (epic #6907, item #6909). It
/// generalises <see cref="ReplayStoragePressure"/> (issue #5877) from one
/// process-wide tally to one <see cref="StoragePressureTally"/> per
/// <see cref="StorageTargetKey"/>, so a saturated account is told apart from a
/// healthy one beside it.
/// <para>
/// <b>Seams.</b> Storage calls are recorded where they are made, against the
/// target the call reaches:
/// </para>
/// <list type="bullet">
/// <item><description>the WAL Azure Table pipeline policy - requests, throttle
/// retries and per-attempt latency - against the provider's account;</description></item>
/// <item><description>a timing decorator on the Lattice grain-state provider -
/// latency, stalls and failures - against <see cref="StorageTargetResolver.GrainStateTarget"/>;</description></item>
/// <item><description>the replay slice reader and the WAL shard's append
/// provider call - foreground latency - against the partition's target;</description></item>
/// <item><description>the WAL GC's head reads, scan pages and trims -
/// background calls - against the partition's target.</description></item>
/// </list>
/// <para>
/// <b>The replay governor is unchanged.</b> <see cref="RecordSliceRead"/> and
/// <see cref="NoteStorageRetry"/> feed <see cref="ReplayStoragePressure"/>'s
/// process-wide aggregate exactly as its own methods did, for every call,
/// whether or not the seam could name a target, so
/// <see cref="ReplayStoragePressureGovernor"/> reads the same inputs it always
/// has.
/// </para>
/// <para>
/// <b>Process-wide, like the aggregate.</b> A silo is one process in
/// production; a test cluster running several silos in one process shares the
/// tallies, as it already shares the aggregate. Tallies are never evicted: the
/// set is bounded by the storage accounts and providers this process has
/// called.
/// </para>
/// <para>
/// This type records only. It wires no governor input and changes no
/// admission behaviour.
/// </para>
/// </summary>
internal static class StoragePressureRecorder
{
    /// <summary>
    /// The stall threshold in force until <see cref="ConfigureStallThreshold"/>
    /// is called: ten seconds, the default of the estate storage stall
    /// threshold option.
    /// </summary>
    internal static readonly TimeSpan DefaultStallThreshold = TimeSpan.FromSeconds(10);

    private static readonly ConcurrentDictionary<StorageTargetKey, StoragePressureTally> Tallies = new();

    private static readonly object RegistrationLock = new();

    // Copy-on-write and append-only, so a tally keeps its index for the life of
    // the process and a reader holding an older array sees a prefix of the new one.
    private static StoragePressureTally[] _registered = [];

    private static long _stallThresholdTicks = ToStopwatchTicks(DefaultStallThreshold);

    /// <summary>
    /// A storage call taking at least this long is a stall. Injected by the
    /// silo from the estate storage stall threshold option through
    /// <see cref="ConfigureStallThreshold"/>; <see cref="DefaultStallThreshold"/>
    /// until then.
    /// </summary>
    internal static TimeSpan StallThreshold =>
        TimeSpan.FromSeconds(Volatile.Read(ref _stallThresholdTicks) / (double)Stopwatch.Frequency);

    /// <summary>The stall threshold in <see cref="Stopwatch"/> ticks, read on every recorded call.</summary>
    internal static long StallThresholdTicks => Volatile.Read(ref _stallThresholdTicks);

    /// <summary>
    /// Sets the stall threshold every subsequently recorded call is judged by.
    /// </summary>
    /// <param name="threshold">The threshold; must be positive.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="threshold"/> is zero or negative.</exception>
    internal static void ConfigureStallThreshold(TimeSpan threshold)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(threshold, TimeSpan.Zero);
        Volatile.Write(ref _stallThresholdTicks, ToStopwatchTicks(threshold));
    }

    /// <summary>
    /// The tallies of <paramref name="target"/>, created on first use, or
    /// <see langword="null"/> for the empty key, so a seam that could not name
    /// its target records nothing per target. A repeat lookup allocates nothing.
    /// </summary>
    /// <param name="target">The storage target.</param>
    internal static StoragePressureTally? For(StorageTargetKey target)
    {
        if (target.IsEmpty)
        {
            return null;
        }

        return Tallies.TryGetValue(target, out var tally)
            ? tally
            : Register(target);
    }

    /// <summary>
    /// Every target's tallies created so far, in creation order (epic #6907,
    /// item #6911). Append-only: a tally keeps its index for the life of the
    /// process, so a reader can keep per-target state in a parallel array.
    /// Reading it allocates nothing, unlike <see cref="ReadAll"/>.
    /// </summary>
    internal static StoragePressureTally[] Registered => Volatile.Read(ref _registered);

    /// <summary>
    /// The tallies of WAL partition <paramref name="partition"/> of
    /// <paramref name="treeId"/>, resolved from the placement pin this silo
    /// last read for the tree (see
    /// <see cref="StorageTargetResolver.TryResolveObservedWalPartition"/>), or
    /// <see langword="null"/> when <paramref name="services"/> registers no
    /// <see cref="StorageTargetResolver"/> or no pin has been read. Never throws:
    /// a seam that records pressure must not fail the call it observes.
    /// </summary>
    /// <param name="services">The caller's services, for example a grain's activation services.</param>
    /// <param name="treeId">The physical tree whose WAL partition is read.</param>
    /// <param name="partition">The WAL partition index.</param>
    internal static StoragePressureTally? ForObservedWalPartition(IServiceProvider? services, string treeId, int partition)
    {
        try
        {
            return services?.GetService(typeof(StorageTargetResolver)) is StorageTargetResolver targets
                && targets.TryResolveObservedWalPartition(treeId, partition, out var target)
                ? For(target)
                : null;
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>
    /// The tallies of the target of <paramref name="provider"/>, a WAL provider
    /// resolved under <paramref name="providerKey"/> (see
    /// <see cref="StorageTargetResolver.ResolveWalProvider"/>), or
    /// <see langword="null"/> when <paramref name="services"/> registers no
    /// <see cref="StorageTargetResolver"/>. Never throws.
    /// </summary>
    /// <param name="services">The caller's services, for example a grain's activation services.</param>
    /// <param name="provider">The WAL provider in hand.</param>
    /// <param name="providerKey">The catalog key it was resolved under.</param>
    internal static StoragePressureTally? ForWalProvider(IServiceProvider? services, IWalStorageProvider? provider, string? providerKey)
    {
        if (provider is null || string.IsNullOrEmpty(providerKey))
        {
            return null;
        }

        try
        {
            return services?.GetService(typeof(StorageTargetResolver)) is StorageTargetResolver targets
                ? For(targets.ResolveWalProvider(provider, providerKey))
                : null;
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>Reads the cumulative tallies of every target recorded so far, in ordinal target order.</summary>
    internal static StoragePressureSample[] ReadAll()
    {
        var samples = Tallies.Values.Select(static tally => tally.Read()).ToArray();
        Array.Sort(samples, static (a, b) => string.CompareOrdinal(a.Target.Value, b.Target.Value));
        return samples;
    }

    /// <summary>
    /// Records one completed replay slice read of <paramref name="elapsedTicks"/>
    /// <see cref="Stopwatch"/> ticks: into the process-wide aggregate exactly as
    /// <see cref="ReplayStoragePressure.RecordSliceRead"/> does, and as a
    /// successful <see cref="StorageCallKind.Foreground"/> call against
    /// <paramref name="target"/> when the reader could name it.
    /// </summary>
    /// <param name="target">The partition's tallies, or <see langword="null"/>.</param>
    /// <param name="elapsedTicks">How long the read took.</param>
    internal static void RecordSliceRead(StoragePressureTally? target, long elapsedTicks)
    {
        ReplayStoragePressure.RecordSliceRead(elapsedTicks);
        target?.Record(StorageCallKind.Foreground, elapsedTicks, failed: false);
    }

    /// <summary>
    /// Reports one retry the storage provider made, with the HTTP status that
    /// caused it: into the process-wide aggregate exactly as
    /// <see cref="ReplayStoragePressure.NoteStorageRetry"/> does, and against
    /// <paramref name="target"/> when the provider could name it.
    /// </summary>
    /// <param name="target">The provider's tallies, or <see langword="null"/>.</param>
    /// <param name="status">The HTTP status of the attempt that was retried, 0 for a transport failure.</param>
    internal static void NoteStorageRetry(StoragePressureTally? target, int status)
    {
        ReplayStoragePressure.NoteStorageRetry(status);
        target?.NoteRetry(status);
    }

    /// <summary>Test-only: restores <see cref="DefaultStallThreshold"/>.</summary>
    internal static void ResetStallThresholdForTest() =>
        Volatile.Write(ref _stallThresholdTicks, ToStopwatchTicks(DefaultStallThreshold));

    private static StoragePressureTally Register(StorageTargetKey target)
    {
        lock (RegistrationLock)
        {
            if (Tallies.TryGetValue(target, out var existing))
            {
                return existing;
            }

            var created = new StoragePressureTally(target);
            var registered = _registered;
            var grown = new StoragePressureTally[registered.Length + 1];
            Array.Copy(registered, grown, registered.Length);
            grown[^1] = created;
            Volatile.Write(ref _registered, grown);
            Tallies[target] = created;
            return created;
        }
    }

    private static long ToStopwatchTicks(TimeSpan threshold)
    {
        var ticks = (Int128)threshold.Ticks * Stopwatch.Frequency / TimeSpan.TicksPerSecond;
        return ticks > long.MaxValue ? long.MaxValue : Math.Max(1L, (long)ticks);
    }
}
