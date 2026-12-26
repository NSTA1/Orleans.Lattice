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

    /// <summary>Asks for <paramref name="page"/> as a caller that asks again.</summary>
    public static async Task<T> AskAsync<T>(Func<Task<T>> page)
    {
        // Set in this method's own flow, so it ends with it.
        RequestContext.Set(LatticeEventConstants.MissingValueRequestContextKey, true);
        return await page();
    }
}
