using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Internal ambient marker for a whole-row merge that publishes nothing to the
/// <see cref="IMutationObserver"/> seam: a bulk append that fills the free space of the
/// shard's last leaf. Bulk loads document that they publish nothing, and a leaf cannot
/// tell their merge from a replication apply, which has to publish.
/// </summary>
/// <remarks>
/// It travels as the <see cref="RequestContext"/> entry
/// <see cref="LatticeEventConstants.SilentMergeRequestContextKey"/>, so it also reaches a
/// leaf the merge is passed on to. A leaf on an earlier build ignores it and publishes. It
/// is a reserved key an external client cannot assert
/// (<c>LatticeCapabilityStrippingCallFilter</c>).
/// </remarks>
internal static class LatticeSilentMergeContext
{
    /// <summary>Gets whether the ambient merge publishes nothing.</summary>
    public static bool Current => RequestContext.Get(LatticeEventConstants.SilentMergeRequestContextKey) is true;

    /// <summary>
    /// Marks the ambient merge as silent until the returned scope is disposed, which
    /// restores the prior value. Safe to nest; disposal is idempotent.
    /// </summary>
    public static IDisposable BeginScope()
    {
        var previous = RequestContext.Get(LatticeEventConstants.SilentMergeRequestContextKey);
        RequestContext.Set(LatticeEventConstants.SilentMergeRequestContextKey, true);
        return new Scope(previous);
    }

    private sealed class Scope(object? previous) : IDisposable
    {
        private bool _disposed;

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            if (previous is null)
            {
                RequestContext.Remove(LatticeEventConstants.SilentMergeRequestContextKey);
            }
            else
            {
                RequestContext.Set(LatticeEventConstants.SilentMergeRequestContextKey, previous);
            }
        }
    }
}
