using System.Diagnostics;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// A shard's retained payload total as last measured by a manifest scan,
/// carried forward by this instance's own phase-2 commits so
/// <see cref="AzureTableWalStorageProvider.GetRetainedByteSizeAsync"/> does not
/// rescan the whole manifest on every call (issue #6762).
/// </summary>
/// <remarks>
/// <para>
/// Any change this instance cannot account for exactly - a trim, a
/// reconciliation, a failed or abandoned commit - drops the cached figure, and
/// the next read measures it again. Writers on other instances never update
/// it, so a cached figure is also re-measured once it is older than
/// <see cref="MaxAge"/>.
/// </para>
/// <para>
/// A commit that lands while a scan runs does not discard the scan: the scan
/// may or may not have summed that commit's rows, so its result is stored plus
/// every byte this instance landed since the scan began. That can over-report
/// by the commits the scan already saw - the bounded over-report the retained
/// size contract permits - but never under-reports. Discarding instead left a
/// busy shard, whose commits overlap nearly every scan, with no cached figure
/// at all, so every caller rescanned the manifest (issue #6796).
/// </para>
/// </remarks>
internal sealed class WalShardRetainedBytes
{
    /// <summary>
    /// How long a measured figure is served before it is measured again, so
    /// commits and trims made by another provider instance reach it.
    /// </summary>
    internal static readonly TimeSpan MaxAge = TimeSpan.FromSeconds(30);

    private readonly object _gate = new();
    private long _invalidations;
    private long _landedTotal;
    private bool _hasValue;
    private long _value;
    private long _measuredAt;

    /// <summary>
    /// Returns the cached figure when there is one no older than
    /// <paramref name="maxAge"/>.
    /// </summary>
    internal bool TryGet(TimeSpan maxAge, out long value)
    {
        lock (_gate)
        {
            if (_hasValue && Stopwatch.GetElapsedTime(_measuredAt) <= maxAge)
            {
                value = _value;
                return true;
            }

            value = 0L;
            return false;
        }
    }

    /// <summary>
    /// Opens a measurement, returning the snapshot <see cref="TryStore"/> needs
    /// to account for commits that land while it runs.
    /// </summary>
    internal Measurement BeginMeasure()
    {
        lock (_gate)
        {
            return new Measurement(_invalidations, _landedTotal);
        }
    }

    /// <summary>
    /// Stores a scan's total, plus the payload this instance committed since
    /// <paramref name="measurement"/> was taken, unless the figure was
    /// invalidated in the meantime.
    /// </summary>
    internal void TryStore(Measurement measurement, long measured, long measureStartedAt)
    {
        lock (_gate)
        {
            if (_invalidations != measurement.Invalidations)
            {
                return;
            }

            _hasValue = true;
            _value = measured + (_landedTotal - measurement.LandedTotal);
            _measuredAt = measureStartedAt;
        }
    }

    /// <summary>
    /// Accounts for a commit that landed <paramref name="payloadBytes"/> of
    /// manifest payload.
    /// </summary>
    internal void EndCommit(long payloadBytes)
    {
        lock (_gate)
        {
            _landedTotal += payloadBytes;
            if (_hasValue)
            {
                _value += payloadBytes;
            }
        }
    }

    /// <summary>
    /// Drops the cached figure after a change this instance cannot account for,
    /// including any measurement still running.
    /// </summary>
    internal void Invalidate()
    {
        lock (_gate)
        {
            _invalidations++;
            _hasValue = false;
        }
    }

    /// <summary>
    /// The state a measurement started from.
    /// </summary>
    internal readonly record struct Measurement(long Invalidations, long LandedTotal);
}