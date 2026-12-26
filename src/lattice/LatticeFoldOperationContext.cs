using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Names the shard fold a call belongs to, by the fold's operation id (issue #6987). The fold's
/// coordinator gives the name to the donor when it opens the fold there, and every saga prepare
/// carried to the survivor for the fold brings it along: a prepare the donor forwards, and one the
/// coordinator's sweep replays. The survivor takes such a prepare into a slot it still has sealed
/// only for the fold it has admitted (<c>ShardRootGrain.FoldAdmission.cs</c>).
/// <para>
/// A shard root that forwards sets the name of its own migration or none, and never passes on one
/// it received. An older build ignores the entry. Stripped from external clients.
/// </para>
/// </summary>
internal static class LatticeFoldOperationContext
{
    /// <summary>The fold the current call belongs to, or <see langword="null"/>.</summary>
    public static string? Current =>
        RequestContext.Get(LatticeEventConstants.FoldOperationRequestContextKey) is string { Length: > 0 } operationId
            ? operationId
            : null;

    /// <summary>
    /// Names <paramref name="operationId"/>, or no fold when it is <see langword="null"/>, for the
    /// calls made until the returned scope is disposed.
    /// </summary>
    public static IDisposable With(string? operationId)
    {
        var previous = Current;
        if (string.Equals(previous, operationId, StringComparison.Ordinal))
            return NoOpDisposable.Instance;

        Set(operationId);
        return new Scope(previous);
    }

    private static void Set(string? operationId)
    {
        if (operationId is null)
            RequestContext.Remove(LatticeEventConstants.FoldOperationRequestContextKey);
        else
            RequestContext.Set(LatticeEventConstants.FoldOperationRequestContextKey, operationId);
    }

    private sealed class Scope(string? previous) : IDisposable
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
