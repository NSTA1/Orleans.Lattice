using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Marks a shard root's reads of the rows it sends to a resize's new tree (#7131). The leaf first applies what
/// is decided on the key, as before any other copy: the new tree would take the batch for open, and a reader
/// there would be refused until its end comes. An older build ignores it. Stripped from external clients.
/// </summary>
internal static class LatticeMirroredRowContext
{
    /// <summary>Whether the row that the current call reads goes to the new tree.</summary>
    public static bool IsActive => RequestContext.Get(LatticeEventConstants.MirroredRowRequestContextKey) is true;

    /// <summary>Marks the calls made until the returned scope is disposed.</summary>
    public static IDisposable BeginScope()
    {
        var previous = RequestContext.Get(LatticeEventConstants.MirroredRowRequestContextKey);
        RequestContext.Set(LatticeEventConstants.MirroredRowRequestContextKey, true);
        return new Scope(previous);
    }

    private sealed class Scope(object? previous) : IDisposable
    {
        private bool _disposed;

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            if (previous is null)
            {
                RequestContext.Remove(LatticeEventConstants.MirroredRowRequestContextKey);
            }
            else
            {
                RequestContext.Set(LatticeEventConstants.MirroredRowRequestContextKey, previous);
            }
        }
    }
}
