using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// The kind of value each CRDT change is for that the current call stages, by key (issue #7094). It goes from a batch's
/// coordinator to the leaves beside the change itself. A silo of v10.6.0 does not look at it, and stores what the batch
/// computed when it staged the change, as it always has.
/// </summary>
internal static class LatticeStagedKindContext
{
    public static Dictionary<string, LatticeMergeMode>? Current =>
        RequestContext.Get(LatticeEventConstants.AtomicBatchKindMapRequestContextKey) as Dictionary<string, LatticeMergeMode>;

    /// <summary>Sets the kinds until the returned scope ends; <see langword="null"/> clears them.</summary>
    public static IDisposable With(Dictionary<string, LatticeMergeMode>? kinds)
    {
        var previous = Current;
        Set(kinds);
        return new Scope(previous);
    }

    /// <summary>The same for a single change; <see cref="LatticeMergeMode.LwwRegister"/> says nothing.</summary>
    public static IDisposable With(string key, LatticeMergeMode kind) =>
        With(kind == LatticeMergeMode.LwwRegister ? null : new(1, StringComparer.Ordinal) { [key] = kind });

    private static void Set(Dictionary<string, LatticeMergeMode>? kinds)
    {
        if (kinds is { Count: > 0 })
            RequestContext.Set(LatticeEventConstants.AtomicBatchKindMapRequestContextKey, kinds);
        else
            RequestContext.Remove(LatticeEventConstants.AtomicBatchKindMapRequestContextKey);
    }

    private sealed class Scope(Dictionary<string, LatticeMergeMode>? previous) : IDisposable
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