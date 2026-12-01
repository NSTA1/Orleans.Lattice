using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Ambient id of the leaf whose WAL replay is issuing commit-log slice reads
/// (issue #5877). The partition's <see cref="LeafReplayCoordinatorGrain"/>
/// reads it to record how far each reader has got, so the replay page cache
/// keeps the pages a reader will read next. Advisory only: a read with no
/// reader is served exactly as one with a reader.
/// </summary>
/// <remarks>
/// Flows through Orleans <see cref="RequestContext"/> keyed
/// <see cref="LatticeEventConstants.ReplayReaderRequestContextKey"/>.
/// </remarks>
internal static class LeafReplayReaderContext
{
    /// <summary>The current reader, or <see langword="null"/> outside a replay scope.</summary>
    public static string? Current
        => RequestContext.Get(LatticeEventConstants.ReplayReaderRequestContextKey) as string;

    /// <summary>
    /// The shard index the current reader judges records by through their stamped shard
    /// index (issue #6166), or <see langword="null"/> when it judges by a shard map or
    /// outside a replay scope.
    /// </summary>
    public static int? StampedShard
        => RequestContext.Get(LatticeEventConstants.ReplayStampedShardRequestContextKey) is int shard ? shard : null;

    /// <summary>
    /// Marks the ambient context with <paramref name="reader"/>, and with
    /// <paramref name="stampedShard"/> when it is given, for the lifetime of the
    /// returned scope, restoring the prior values on disposal.
    /// </summary>
    public static IDisposable BeginScope(string reader, int? stampedShard = null)
    {
        ArgumentNullException.ThrowIfNull(reader);
        var previous = Current;
        var previousShard = StampedShard;
        RequestContext.Set(LatticeEventConstants.ReplayReaderRequestContextKey, reader);
        if (stampedShard is int shard)
            RequestContext.Set(LatticeEventConstants.ReplayStampedShardRequestContextKey, shard);
        else
            RequestContext.Remove(LatticeEventConstants.ReplayStampedShardRequestContextKey);
        return new Scope(previous, previousShard);
    }

    private sealed class Scope(string? previous, int? previousShard) : IDisposable
    {
        private bool _disposed;

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            if (previous is null)
                RequestContext.Remove(LatticeEventConstants.ReplayReaderRequestContextKey);
            else
                RequestContext.Set(LatticeEventConstants.ReplayReaderRequestContextKey, previous);
            if (previousShard is int shard)
                RequestContext.Set(LatticeEventConstants.ReplayStampedShardRequestContextKey, shard);
            else
                RequestContext.Remove(LatticeEventConstants.ReplayStampedShardRequestContextKey);
        }
    }
}
