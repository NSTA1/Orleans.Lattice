namespace Orleans.Lattice;

/// <summary>
/// The single rule both reserved-namespace guards apply to a user-origin mutation
/// of another tenant's <c>t/{tenant}/</c> tree (issue #6386): such a crossing is
/// admitted to the access gate only when the tenant gate decides it, and is
/// otherwise denied fail-closed as an authorization failure.
/// </summary>
/// <remarks>
/// <para>
/// A crossing is a well-formed tenant-scoped id whose owning tenant differs from
/// the ambient active tenant. It is not a namespace misuse: the tenant gate admits
/// it exactly when the owning tenant issued an Active delegated grant carrying the
/// requested operation to the active tenant. Refusing it in the reserved-namespace
/// guard as an invalid argument made every delegated Write grant unusable, because
/// the guard ran before the gate could consult the grant.
/// </para>
/// <para>
/// When the gate cannot decide the crossing - no tenancy marker, no real access
/// gate, or a bypassed gate - the guard throws
/// <see cref="LatticeAuthorizationDeniedException"/> rather than falling through,
/// since nothing downstream would refuse it. A malformed <c>t/</c> id, or a
/// <c>t/</c> id addressed with no active tenant, is not a crossing and stays a
/// reserved-namespace rejection at the caller.
/// </para>
/// </remarks>
internal static class LatticeTenantCrossingGuard
{
    /// <summary>
    /// Returns <c>true</c> when <paramref name="treeId"/> is a well-formed
    /// tenant-scoped id owned by a tenant other than the ambient active tenant.
    /// </summary>
    /// <param name="treeId">The (already composed) tree id. Must not be <c>null</c>.</param>
    /// <returns><c>true</c> for a cross-tenant crossing; otherwise <c>false</c>.</returns>
    public static bool IsCrossing(string treeId)
    {
        if (LatticeActiveTenantContext.Current is not { Value: not null } activeTenant)
        {
            return false;
        }

        return LatticeTenantTrees.TryGetTenant(treeId, out var owner) && !owner.Equals(activeTenant);
    }

    /// <summary>
    /// Builds the fail-closed denial for a crossing the access gate cannot decide.
    /// </summary>
    /// <param name="treeId">The crossed tree id.</param>
    /// <param name="operation">The operation being attempted.</param>
    /// <returns>The exception to throw.</returns>
    public static LatticeAuthorizationDeniedException CreateUndecidableCrossingDenial(
        string treeId,
        LatticeOperation operation) =>
        new(
            treeId,
            operation,
            LatticeSubject.AnonymousSubjectId,
            $"Tree ID '{treeId}' belongs to another tenant than the active tenant, and no tenant gate is "
            + "registered to decide the crossing against a delegated grant. Cross-tenant mutation is refused.");
}
