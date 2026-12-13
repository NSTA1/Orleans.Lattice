using System.Diagnostics;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// A shard's retained payload total as last measured by a manifest scan,
/// carried forward by this instance's own phase-2 commits so
/// <see cref="AzureTableWalStorageProvider.GetRetainedByteSizeAsync"/> does not
/// rescan the whole manifest on every call (issue #6762).
/// </summary>
/// <remarks>
/// Any change this instance cannot account for exactly - a trim, a
/// reconciliation, a failed or abandoned commit - drops the cached figure, and
/// the next read measures it again. Writers on other instances never update
/// it, so a cached figure is also re-measured once it is older than
/// <see cref="MaxAge"/>. A scan only stores its result when nothing changed the
/// shard while it ran, so a figure is never older than the rows it summed.
/// </remarks>
internal sealed class WalShardRetainedBytes
{
    /// <summary>
    /// How long a measured figure is served before it is measured again, so
    /// commits and trims made by another provider instance reach it.
    /// </summary>
    internal static readonly TimeSpan MaxAge = TimeSpan.FromSeconds(30);

    private readonly object _gate = new();
    private long _version;
    private bool _hasValue;
    private long _value;
    private long _measuredAt;
    private long _stores;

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
    /// Opens a measurement: the returned version must still be current when
    /// <see cref="TryStore"/> is called for the result to be kept.
    /// </summary>
    internal long BeginMeasure()
    {
        lock (_gate)
        {
            return _version;
        }
    }

    /// <summary>
    /// Stores a scan's total unless the shard changed after
    /// <paramref name="version"/> was taken.
    /// </summary>
    internal void TryStore(long version, long measured, long measureStartedAt)
    {
        lock (_gate)
        {
            if (_version != version)
            {
                return;
            }

            _hasValue = true;
            _value = measured;
            _measuredAt = measureStartedAt;
            _stores++;
        }
    }

    /// <summary>
    /// Marks the start of a commit of new manifest rows. A measurement already
    /// running cannot tell whether it saw them, so it is not kept; the returned
    /// token is passed to <see cref="EndCommit"/>.
    /// </summary>
    internal long BeginCommit()
    {
        lock (_gate)
        {
            _version++;
            return _stores;
        }
    }

    /// <summary>
    /// Accounts for a commit opened with <see cref="BeginCommit"/> that landed
    /// <paramref name="payloadBytes"/> of manifest payload. A figure measured
    /// while the commit was in flight may or may not include those rows, so it
    /// is dropped rather than added to.
    /// </summary>
    internal void EndCommit(long token, long payloadBytes)
    {
        lock (_gate)
        {
            _version++;
            if (_stores != token)
            {
                _hasValue = false;
            }
            else if (_hasValue)
            {
                _value += payloadBytes;
            }
        }
    }

    /// <summary>
    /// Drops the cached figure after a change this instance cannot account for.
    /// </summary>
    internal void Invalidate()
    {
        lock (_gate)
        {
            _version++;
            _hasValue = false;
        }
    }
}
