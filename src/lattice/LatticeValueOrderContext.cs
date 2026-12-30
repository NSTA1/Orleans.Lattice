using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// The order by which values count that a batch has prepared elsewhere, by key. It goes with a prepare that is copied to
/// another shard or region, and with the end of a batch to a leaf that never had the prepare: they say what the original
/// says. Without it a leaf answers for its own tree.
/// </summary>
/// <remarks>
/// It travels as numbers, in a type that v10.6.0 reads too: a silo that cannot read what a call carries fails the call.
/// v10.6.0 does not look at it. Reserved, and stripped from external clients
/// (<c>LatticeCapabilityStrippingCallFilter</c>).
/// </remarks>
internal static class LatticeValueOrderContext
{
    private static Dictionary<string, byte>? Current =>
        RequestContext.Get(LatticeEventConstants.BatchValueOrdersRequestContextKey) as Dictionary<string, byte>;

    /// <summary>What the call says of <paramref name="key"/>, or <see langword="null"/>.</summary>
    public static BatchValueOrder? Of(string key) =>
        Current?.TryGetValue(key, out var order) == true ? BatchValueOrders.Known((BatchValueOrder)order) : null;

    /// <summary>
    /// Says <paramref name="orders"/> until the returned scope ends, or nothing: a call never inherits those of another.
    /// Costs nothing when there is nothing to say or to clear.
    /// </summary>
    public static IDisposable? With(Dictionary<string, BatchValueOrder>? orders)
    {
        var previous = Current;
        if (orders is not { Count: > 0 } && previous is null)
            return null;
        Set(orders?.ToDictionary(static said => said.Key, static said => (byte)said.Value, StringComparer.Ordinal));
        return new Scope(previous);
    }

    /// <summary>The same for a single value.</summary>
    public static IDisposable? With(string key, BatchValueOrder? order) =>
        With(order is { } said ? new(1, StringComparer.Ordinal) { [key] = said } : null);

    private static void Set(Dictionary<string, byte>? orders)
    {
        if (orders is { Count: > 0 })
            RequestContext.Set(LatticeEventConstants.BatchValueOrdersRequestContextKey, orders);
        else
            RequestContext.Remove(LatticeEventConstants.BatchValueOrdersRequestContextKey);
    }

    private sealed class Scope(Dictionary<string, byte>? previous) : IDisposable
    {
        private bool _disposed;

        public void Dispose()
        {
            if (_disposed)
                return;
            _disposed = true;
            Set(previous);
        }
    }
}
