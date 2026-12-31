using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Marks a scan's or a count's page that is asked for again when a leaf refuses it, because a batch has
/// committed a value whose delivery to that leaf is still on its way (issue #7117). A caller of an older
/// build does not send it and would hand the refusal to its user, so it gets the leaf's own rows as before.
/// Stripped from external clients.
/// </summary>
internal static class LatticeMissingValueContext
{
    /// <summary>
    /// How long scans and counts wait for such a value: one scan for all of them, and a leaf's scans for one
    /// batch's. It normally comes within milliseconds. One that never comes must not stop them for good.
    /// </summary>
    public static readonly TimeSpan MaxWait = TimeSpan.FromSeconds(10);

    /// <summary>Whether the current call comes from a caller that asks again.</summary>
    public static bool IsActive => RequestContext.Get(LatticeEventConstants.MissingValueRequestContextKey) is true;

    private static readonly object Yes = true;

    /// <summary>
    /// Marks the calls that the calling async method makes from here on, unless whoever started it has marked them already. Each entry that is set in the request context copies all of them,
    /// and a scan of few rows starts a page on every shard.
    /// </summary>
    public static void Mark()
    {
        if (!IsActive)
            RequestContext.Set(LatticeEventConstants.MissingValueRequestContextKey, Yes);
    }

    /// <summary>For a page that is not asked for again.</summary>
    public static void Unmark() => RequestContext.Remove(LatticeEventConstants.MissingValueRequestContextKey);

    /// <summary>Marks all pages that are started until the scope is disposed. They keep the mark, and nothing else has it.</summary>
    public static Scope BeginScope()
    {
        var isOuter = !IsActive;
        Mark();
        return new Scope(isOuter);
    }

    internal readonly struct Scope(bool isOuter) : IDisposable
    {
        public void Dispose()
        {
            if (isOuter)
                Unmark();
        }
    }
}
