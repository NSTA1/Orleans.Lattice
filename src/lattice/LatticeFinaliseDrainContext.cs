using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Marks the calls of a split's or fold's finalise drain, the last one, which runs after the
/// shard map has changed (#6963). A shard root that imports its rows then passes tombstones on
/// for slots it has itself given away since. Flows with the grain calls it covers, so each
/// shard on the way passes them on in turn; an older build ignores it. Stripped from external
/// clients.
/// </summary>
internal static class LatticeFinaliseDrainContext
{
    /// <summary>Whether the current call belongs to a finalise drain.</summary>
    public static bool IsActive => RequestContext.Get(LatticeEventConstants.FinaliseDrainRequestContextKey) is true;

    /// <summary>Marks the calls made until the returned scope is disposed.</summary>
    public static IDisposable BeginScope()
    {
        var previous = RequestContext.Get(LatticeEventConstants.FinaliseDrainRequestContextKey);
        RequestContext.Set(LatticeEventConstants.FinaliseDrainRequestContextKey, true);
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
                RequestContext.Remove(LatticeEventConstants.FinaliseDrainRequestContextKey);
            }
            else
            {
                RequestContext.Set(LatticeEventConstants.FinaliseDrainRequestContextKey, previous);
            }
        }
    }
}
