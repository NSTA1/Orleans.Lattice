using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Carries the keys of a committed batch that its end leaves out for the shard it is sent to (issue #7131): the shard that had them before has a newer row for them, and that row comes with
/// the move. For these keys the batch is over there all the same. The values alone cannot say so, since the end of a batch can come in parts.
/// <para>
/// A silo of an older build does not read it. Reserved, and stripped from external clients (<c>LatticeCapabilityStrippingCallFilter</c>).
/// </para>
/// </summary>
internal static class LatticeTerminalReplacedContext
{
    /// <summary>The keys the ambient end leaves out, or <see langword="null"/>.</summary>
    public static string[]? Current => RequestContext.Get(LatticeEventConstants.TerminalReplacedRequestContextKey) as string[];

    /// <summary>
    /// Carries <paramref name="keys"/> until the returned scope is disposed. With <see langword="null"/> or none it clears the carrier, so that a call never inherits those of another.
    /// </summary>
    /// <param name="keys">The keys that are left out.</param>
    /// <returns>A scope that restores the previous value, or <see langword="null"/> if there is nothing to carry or to clear.</returns>
    public static IDisposable? With(string[]? keys)
    {
        var previous = Current;
        if (keys is not { Length: > 0 } && previous is null)
            return null;
        Set(keys is { Length: > 0 } ? keys : null);
        return new Scope(previous);
    }

    private static void Set(string[]? keys)
    {
        if (keys is null)
            RequestContext.Remove(LatticeEventConstants.TerminalReplacedRequestContextKey);
        else
            RequestContext.Set(LatticeEventConstants.TerminalReplacedRequestContextKey, keys);
    }

    private sealed class Scope(string[]? previous) : IDisposable
    {
        public void Dispose() => Set(previous);
    }
}
