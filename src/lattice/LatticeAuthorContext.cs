using Orleans.Lattice.BPlusTree;
using Orleans.Runtime;

namespace Orleans.Lattice;

/// <summary>
/// Internal ambient carrier for the authenticated principal that authored the
/// current write, so the leaf can record it on the write's history revision
/// (<see cref="EntryRevision.Principal"/>, issue #6394).
/// </summary>
/// <remarks>
/// <para>
/// Only a trusted server-side writer sets it: one that resolved the caller's
/// authenticated subject itself (for example the access administration facade
/// through the membership resolver), never one that copies a value supplied by
/// a caller or carried on the wire. The
/// <see cref="LatticeEventConstants.AuthorPrincipalRequestContextKey"/> key is
/// stripped from external clients by
/// <see cref="LatticeCapabilityStrippingCallFilter"/>.
/// </para>
/// <para>
/// The value is honoured only under a system-origin scope
/// (<see cref="LatticeAccessGateContext.IsSystemOrigin"/>), which every trusted
/// writer already opens around its store writes: <see cref="CurrentTrusted"/>
/// returns <see langword="null"/> otherwise, so a user-origin write records no
/// author even if the key were somehow present.
/// </para>
/// </remarks>
internal static class LatticeAuthorContext
{
    /// <summary>
    /// Gets the principal on the ambient <see cref="RequestContext"/>, or
    /// <see langword="null"/> when none is set.
    /// </summary>
    public static string? Current =>
        RequestContext.Get(LatticeEventConstants.AuthorPrincipalRequestContextKey) as string;

    /// <summary>
    /// Gets the principal to record on a write: <see cref="Current"/> when a
    /// system-origin scope is active, otherwise <see langword="null"/>.
    /// </summary>
    public static string? CurrentTrusted =>
        LatticeAccessGateContext.IsSystemOrigin ? Current : null;

    /// <summary>
    /// Resolves the authenticated caller's subject id through the membership
    /// seam, for a trusted writer to pass to <see cref="Enter"/>. The anonymous
    /// subject resolves to <see langword="null"/>, so an unauthenticated write
    /// records no author.
    /// </summary>
    /// <remarks>
    /// Call <see cref="Enter"/> in the caller's own frame with the result: a
    /// <see cref="RequestContext"/> value set inside an awaited async method
    /// does not flow back out to its caller.
    /// </remarks>
    /// <param name="membership">The registered membership context, or <see langword="null"/>.</param>
    /// <param name="cancellationToken">Cancels the resolution.</param>
    /// <returns>The subject id, or <see langword="null"/> for the anonymous subject.</returns>
    public static async ValueTask<string?> ResolvePrincipalAsync(
        ILatticeMembershipContext? membership,
        CancellationToken cancellationToken)
    {
        var subject = await LatticeAccessGateSubjectResolver.ResolveAsync(membership, cancellationToken).ConfigureAwait(false);
        return subject.IsAnonymous ? null : subject.SubjectId;
    }

    /// <summary>
    /// Sets the authoring principal for the lifetime of the returned scope,
    /// restoring the prior value on <see cref="IDisposable.Dispose"/>. A
    /// <see langword="null"/> or empty <paramref name="principal"/> clears the
    /// value, so an anonymous caller never inherits an outer author. Safe to
    /// nest; disposal is idempotent.
    /// </summary>
    /// <param name="principal">The authenticated subject id, or <see langword="null"/>.</param>
    /// <returns>A scope that restores the prior value.</returns>
    public static IDisposable Enter(string? principal)
    {
        var previous = Current;
        if (string.IsNullOrEmpty(principal))
        {
            RequestContext.Remove(LatticeEventConstants.AuthorPrincipalRequestContextKey);
        }
        else
        {
            RequestContext.Set(LatticeEventConstants.AuthorPrincipalRequestContextKey, principal);
        }

        return new Scope(previous);
    }

    private sealed class Scope(string? previous) : IDisposable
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
                RequestContext.Remove(LatticeEventConstants.AuthorPrincipalRequestContextKey);
            }
            else
            {
                RequestContext.Set(LatticeEventConstants.AuthorPrincipalRequestContextKey, previous);
            }
        }
    }
}
