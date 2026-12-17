using Orleans.Lattice.BPlusTree;

namespace Orleans.Lattice.Tests.Wal;

/// <summary>
/// A WAL storage provider that delegates to an <see cref="InMemoryWalStorageProvider"/>
/// and can fail the next append to one tree with an exception of the test's choosing
/// (issue #6863). It classifies <see cref="IOException"/> and
/// <see cref="TimeoutException"/> as transient, standing in for the Azure Table
/// provider's <c>500 OperationTimedOut</c> and its issue #5810 refusal; anything else
/// is a permanent fault.
/// </summary>
internal sealed class FaultingWalStorageProvider : IWalStorageProvider
{
    private readonly IWalStorageProvider _inner = new InMemoryWalStorageProvider();
    private readonly object _gate = new();
    private string? _faultTree;
    private Func<Exception>? _fault;
    private int _remaining;

    /// <summary>
    /// Fails the next <paramref name="count"/> appends to <paramref name="treeId"/> with
    /// <paramref name="fault"/>: a count above the shard root's own attempts at a leaf
    /// dispatch lets the fault reach the caller.
    /// </summary>
    public void FailNextAppends(string treeId, int count, Func<Exception> fault)
    {
        lock (_gate)
        {
            _faultTree = treeId;
            _fault = fault;
            _remaining = count;
        }
    }

    /// <summary>Disarms a fault that has not fired.</summary>
    public void Disarm()
    {
        lock (_gate)
        {
            _faultTree = null;
            _fault = null;
            _remaining = 0;
        }
    }

    /// <summary>
    /// Makes the next <paramref name="count"/> appends to <paramref name="treeId"/> wait until
    /// cancelled, so the WAL shard's flush deadline gives up on them.
    /// </summary>
    public void HangNextAppends(string treeId, int count)
        => FailNextAppends(treeId, count, static () => HangSignal.Instance);

    public bool IsTransientAppendFault(Exception fault) => fault is IOException or TimeoutException;

    private void ThrowIfArmed(string treeId)
    {
        Func<Exception>? fault = null;
        lock (_gate)
        {
            if (_fault is not null && string.Equals(_faultTree, treeId, StringComparison.Ordinal))
            {
                fault = _fault;
                if (--_remaining <= 0)
                {
                    _fault = null;
                    _faultTree = null;
                }
            }
        }

        if (fault is not null)
        {
            throw fault();
        }
    }

    public Task AppendBatchAsync(string treeId, int shardIndex, IReadOnlyList<WalEntry> entries, CancellationToken cancellationToken)
    {
        if (HangIfArmed(treeId, cancellationToken) is { } hang)
        {
            return hang;
        }

        return _inner.AppendBatchAsync(treeId, shardIndex, entries, cancellationToken);
    }

    public Task AppendEncodedBatchAsync(
        string treeId, int shardIndex, ReadOnlyMemory<ArraySegment<byte>> encodedEntries,
        ReadOnlyMemory<long> offsets, IWalRecordEncoder encoder, CancellationToken cancellationToken)
    {
        if (HangIfArmed(treeId, cancellationToken) is { } hang)
        {
            return hang;
        }

        return _inner.AppendEncodedBatchAsync(treeId, shardIndex, encodedEntries, offsets, encoder, cancellationToken);
    }

    /// <summary>
    /// Throws an armed fault, or returns a task that completes only when
    /// <paramref name="cancellationToken"/> is cancelled for an armed hang.
    /// </summary>
    private Task? HangIfArmed(string treeId, CancellationToken cancellationToken)
    {
        try
        {
            ThrowIfArmed(treeId);
            return null;
        }
        catch (HangSignal)
        {
            return Task.Delay(Timeout.Infinite, cancellationToken);
        }
    }

    public IAsyncEnumerable<WalEntry> ReadAsync(
        string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries, CancellationToken cancellationToken)
        => _inner.ReadAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, cancellationToken);

    public Task<WalShardEncodedPage> ReadEncodedAsync(
        string treeId, int shardIndex, long fromOffsetExclusive, int maxEntries,
        IWalRecordEncoder encoder, CancellationToken cancellationToken)
        => _inner.ReadEncodedAsync(treeId, shardIndex, fromOffsetExclusive, maxEntries, encoder, cancellationToken);

    public IAsyncEnumerable<WalEntry> ReadFilteredAsync(
        string treeId, int shardIndex, long fromOffsetExclusive, long toOffsetInclusive, int maxEntries,
        WalKeyFilter filter, CancellationToken cancellationToken)
        => _inner.ReadFilteredAsync(treeId, shardIndex, fromOffsetExclusive, toOffsetInclusive, maxEntries, filter, cancellationToken);

    public Task<long> GetHighestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        => _inner.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken);

    public Task<long> GetLowestOffsetAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        => _inner.GetLowestOffsetAsync(treeId, shardIndex, cancellationToken);

    public Task TrimAsync(string treeId, int shardIndex, long throughOffsetInclusive, CancellationToken cancellationToken)
        => _inner.TrimAsync(treeId, shardIndex, throughOffsetInclusive, cancellationToken);

    public Task<long?> GetTrimWatermarkAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        => _inner.GetTrimWatermarkAsync(treeId, shardIndex, cancellationToken);

    public Task EvaluateCompactionAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        => _inner.EvaluateCompactionAsync(treeId, shardIndex, cancellationToken);

    public Task ReconcileAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        => _inner.ReconcileAsync(treeId, shardIndex, cancellationToken);

    public Task<long> GetRetainedByteSizeAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        => _inner.GetRetainedByteSizeAsync(treeId, shardIndex, cancellationToken);

    public Task<long> GetPhysicalByteSizeAsync(string treeId, int shardIndex, CancellationToken cancellationToken)
        => _inner.GetPhysicalByteSizeAsync(treeId, shardIndex, cancellationToken);

    /// <summary>Marks an armed append that hangs rather than faults.</summary>
    private sealed class HangSignal : Exception
    {
        public static readonly HangSignal Instance = new();
    }
}
