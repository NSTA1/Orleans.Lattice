using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Carries the CRDT changes of a committed batch beside its values (issue #7141). A leaf that holds no prepare of a key
/// adds the change. The value is the one of the time the change was staged, with amounts in it that may have been
/// deleted since. A leaf of an older build joins the value, as it always has.
/// </summary>
/// <remarks>
/// The kinds go through <see cref="LatticeStagedKindContext"/>. Both are reserved, and stripped from external clients
/// (<c>LatticeCapabilityStrippingCallFilter</c>).
/// </remarks>
internal static class LatticeTerminalChangeContext
{
    /// <summary>The changes by key, or <see langword="null"/>.</summary>
    public static Dictionary<string, byte[]>? Current =>
        RequestContext.Get(LatticeEventConstants.TerminalChangesRequestContextKey) as Dictionary<string, byte[]>;

    /// <summary>The kind of a carried change, or <see cref="LatticeMergeMode.LwwRegister"/> if the batch does not say, as in a tree that declares it.</summary>
    public static LatticeMergeMode KindOf(string key) =>
        LatticeStagedKindContext.Current?.GetValueOrDefault(key) ?? LatticeMergeMode.LwwRegister;

    /// <summary>
    /// Carries <paramref name="changes"/> until the returned scope is disposed, or nothing: a call never inherits the
    /// changes of another. Costs nothing when there is nothing to carry or to clear.
    /// </summary>
    public static IDisposable? With(Dictionary<string, (byte[] Delta, LatticeMergeMode Kind)>? changes)
    {
        var previous = Current;
        if (changes is not { Count: > 0 })
        {
            if (previous is null)
                return null;
            Set(null);
            return new Scope(previous, LatticeStagedKindContext.With(null));
        }

        Set(changes.ToDictionary(static change => change.Key, static change => change.Value.Delta, StringComparer.Ordinal));
        return new Scope(previous, LatticeStagedKindContext.With(changes.ToDictionary(static change => change.Key, static change => change.Value.Kind, StringComparer.Ordinal)));
    }

    private static void Set(Dictionary<string, byte[]>? changes)
    {
        if (changes is null)
            RequestContext.Remove(LatticeEventConstants.TerminalChangesRequestContextKey);
        else
            RequestContext.Set(LatticeEventConstants.TerminalChangesRequestContextKey, changes);
    }

    private sealed class Scope(Dictionary<string, byte[]>? previous, IDisposable kinds) : IDisposable
    {
        public void Dispose()
        {
            kinds.Dispose();
            Set(previous);
        }
    }
}
