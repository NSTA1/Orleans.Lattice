using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Carries, beside the changes of a committed batch (<see cref="LatticeTerminalChangeContext"/>), the delete or plain value that each was made on (issue #7131). A sweep passes the end of a
/// decided batch on before the rows, and the row that follows has the change in it already. So the shard that gets it would never log that something had been deleted under it, and an
/// opening would add the change to the deleted amount. The prepare of an open batch is passed on with it too.
/// <para>
/// A silo of an older build does not read it. Reserved, and stripped from external clients (<c>LatticeCapabilityStrippingCallFilter</c>).
/// </para>
/// </summary>
internal static class LatticeTerminalMadeOnContext
{
    /// <summary>The deletes by key, or <see langword="null"/>.</summary>
    public static Dictionary<string, HybridLogicalClock>? Current =>
        RequestContext.Get(LatticeEventConstants.TerminalMadeOnRequestContextKey) as Dictionary<string, HybridLogicalClock>;

    /// <summary>What the change of <paramref name="key"/> was made on, or <see langword="null"/> if the call does not say.</summary>
    public static HybridLogicalClock? Of(string key) => Current?.TryGetValue(key, out var delete) == true ? delete : null;

    /// <summary>
    /// Carries <paramref name="deletes"/> until the returned scope is disposed. With <see langword="null"/> it clears the carrier, so that a call never inherits those of another.
    /// </summary>
    /// <param name="deletes">The deletes by key.</param>
    /// <returns>A scope that restores the previous value, or <see langword="null"/> if there is nothing to carry or to clear.</returns>
    public static IDisposable? With(Dictionary<string, HybridLogicalClock>? deletes)
    {
        var previous = Current;
        if (deletes is null && previous is null)
            return null;
        Set(deletes);
        return new Scope(previous);
    }

    private static void Set(Dictionary<string, HybridLogicalClock>? deletes)
    {
        if (deletes is null)
            RequestContext.Remove(LatticeEventConstants.TerminalMadeOnRequestContextKey);
        else
            RequestContext.Set(LatticeEventConstants.TerminalMadeOnRequestContextKey, deletes);
    }

    private sealed class Scope(Dictionary<string, HybridLogicalClock>? previous) : IDisposable
    {
        public void Dispose() => Set(previous);
    }
}
