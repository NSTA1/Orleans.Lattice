using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Carries which keys of a committed saga are deletes, beside the terminal's committed values
/// (issue #6990). A leaf that holds no prepare for a key takes the key's outcome from the
/// terminal, and the values alone cannot say that it is a delete.
/// <para>
/// Each key maps to whether the terminal's values also hold it, as an empty placeholder. The
/// saga sends its deletes that way, so that a leaf of an older build does what it always did. A
/// delete that is passed on without a placeholder is ignored by an older leaf, which would
/// otherwise store the placeholder as a live row.
/// </para>
/// <para>
/// Reserved, and stripped from external clients (<c>LatticeCapabilityStrippingCallFilter</c>).
/// </para>
/// </summary>
internal static class LatticeTerminalDeleteContext
{
    /// <summary>The deleted keys carried by the ambient terminal, or <see langword="null"/>.</summary>
    public static Dictionary<string, bool>? Current =>
        RequestContext.Get(LatticeEventConstants.TerminalDeletesRequestContextKey) as Dictionary<string, bool>;

    /// <summary>
    /// Carries <paramref name="deletes"/> until the returned scope is disposed. A
    /// <see langword="null"/> or empty map clears the carrier, so that a call never inherits the
    /// deletes of another. Costs nothing when there is nothing to carry or to clear.
    /// </summary>
    /// <param name="deletes">Each deleted key, with whether the terminal's values also hold it.</param>
    /// <returns>A scope that restores the previous value, or <see langword="null"/>.</returns>
    public static IDisposable? With(Dictionary<string, bool>? deletes)
    {
        var previous = Current;
        if (deletes is { Count: > 0 })
        {
            RequestContext.Set(LatticeEventConstants.TerminalDeletesRequestContextKey, deletes);
        }
        else if (previous is null)
        {
            return null;
        }
        else
        {
            RequestContext.Remove(LatticeEventConstants.TerminalDeletesRequestContextKey);
        }

        return new Scope(previous);
    }

    private sealed class Scope(Dictionary<string, bool>? previous) : IDisposable
    {
        public void Dispose()
        {
            if (previous is null)
                RequestContext.Remove(LatticeEventConstants.TerminalDeletesRequestContextKey);
            else
                RequestContext.Set(LatticeEventConstants.TerminalDeletesRequestContextKey, previous);
        }
    }
}
