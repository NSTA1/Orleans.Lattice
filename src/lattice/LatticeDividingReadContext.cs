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
/// Set once per page, in the page's own async method: it covers the calls that method makes, and is gone
/// with it, so nothing the caller does afterwards has it. A leaf may report to its shard root under it,
/// but no such report reads a leaf's range, so an older shard root never passes it on.
/// </remarks>
internal static class LatticeDividingReadContext
{
    private static readonly object Yes = true;

    /// <summary>Whether the current call comes from a shard root that understands.</summary>
    public static bool IsActive => RequestContext.Get(LatticeEventConstants.DividingReadRequestContextKey) is true;

    /// <summary>Marks the calls that the calling async method makes from here on.</summary>
    public static void Mark() => RequestContext.Set(LatticeEventConstants.DividingReadRequestContextKey, Yes);
}
