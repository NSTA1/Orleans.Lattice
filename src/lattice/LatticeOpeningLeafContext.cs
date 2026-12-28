using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Marks a call that is made again because its leaf was still opening (issue #7015). The caller waits between two
/// tries, so the leaf refuses at once while it is not open, also if nobody has waited for it yet: the leaf's activation
/// may have been replaced, and a second full wait would outlast the caller. A leaf of an older build waits as it always did.
/// Stripped from external clients.
/// </summary>
internal static class LatticeOpeningLeafContext
{
    /// <summary>
    /// Whether the current call has been refused before and will be made again. Takes the mark off, for the rest of the
    /// calling method: the leaf's own reading of the log, which it may start next, waits for others as ever.
    /// </summary>
    public static bool TakeRepeated()
    {
        if (RequestContext.Get(LatticeEventConstants.OpeningLeafRequestContextKey) is not true)
            return false;
        RequestContext.Remove(LatticeEventConstants.OpeningLeafRequestContextKey);
        return true;
    }

    /// <summary>Marks the calls that the current method makes from here on.</summary>
    public static void MarkRepeated() => RequestContext.Set(LatticeEventConstants.OpeningLeafRequestContextKey, true);
}