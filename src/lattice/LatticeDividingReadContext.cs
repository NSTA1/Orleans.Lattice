using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Marks a shard root's reads of its leaves for a scan, a count or diagnostics (#6966). It
/// says that the shard root understands a dividing leaf that answers for the half it is
/// moving as well. An older shard root does not send it and gets the leaf's own rows only,
/// as from an older leaf: the wider answer would make it count that half twice, or drop the
/// leaf from a reverse scan. Stripped from external clients.
/// </summary>
/// <remarks>
/// Set once per page and restored before the page method returns, so it covers the page's own
/// calls and nothing the caller does afterwards. A leaf may report to its shard root under it,
/// but no such report reads a leaf's range, so an older shard root never passes it on.
/// </remarks>
internal static class LatticeDividingReadContext
{
    /// <summary>Whether the current call comes from a shard root that understands.</summary>
    public static bool IsActive => RequestContext.Get(LatticeEventConstants.DividingReadRequestContextKey) is true;

    /// <summary>Marks the calls started until the returned scope is disposed.</summary>
    public static Scope BeginScope()
    {
        var previous = RequestContext.Get(LatticeEventConstants.DividingReadRequestContextKey);
        RequestContext.Set(LatticeEventConstants.DividingReadRequestContextKey, true);
        return new Scope(previous);
    }

    internal readonly struct Scope(object? previous) : IDisposable
    {
        public void Dispose()
        {
            if (previous is null)
            {
                RequestContext.Remove(LatticeEventConstants.DividingReadRequestContextKey);
            }
            else
            {
                RequestContext.Set(LatticeEventConstants.DividingReadRequestContextKey, previous);
            }
        }
    }
}
