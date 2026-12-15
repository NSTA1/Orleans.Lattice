namespace Orleans.Lattice.Tenancy;

/// <summary>
/// The per-silo tenant-policy decision engine: answers tenant-scoped policy
/// questions against a compiled snapshot of the tenant registry, synchronously
/// and in-memory. It resolves which tenants a subject may act as, validates a
/// subject's active-tenant selection, and resolves cross-tenant grants. The
/// snapshot is refreshed off the registry's change-feed by the compiled
/// tenant-policy snapshot maintainer, so decisions reflect committed registry
/// edits without a restart (eventual snapshot consistency).
/// </summary>
/// <remarks>
/// <para>
/// This engine is a decision surface only. Registering it does not wire
/// enforcement: nothing on the data path consults the engine until a later
/// feature wires it in. It answers questions; it does not fence traffic.
/// </para>
/// <para>
/// Every evaluate method is a warm, allocation-light lookup over the immutable
/// compiled snapshot: dictionary and set probes, no storage I/O and no LINQ
/// materialization on the decision path. A denial allocates its human-readable
/// reason; a plain allow does not.
/// </para>
/// </remarks>
public interface ITenantPolicyEngine
{
    /// <summary>
    /// The monotonically increasing epoch of the current compiled snapshot. It
    /// advances every time the snapshot is rebuilt from a committed registry
    /// change, so a caller can detect that its cached decisions may be stale. A
    /// later strict-consistency feature can fence enforcement on this epoch; this
    /// engine only produces it.
    /// </summary>
    long CurrentEpoch { get; }

    /// <summary>
    /// Resolves the set of tenants <paramref name="subjectId"/> may act as - the
    /// tenants for which it is a registered tenant-admin subject, or, while
    /// delegated tenant access administration is enabled, an exact admin or member
    /// entry. Groups are not considered; see
    /// <see cref="ResolveAllowedTenants(string, IReadOnlyCollection{string})"/>.
    /// </summary>
    /// <param name="subjectId">The caller subject id. Must not be <c>null</c>.</param>
    /// <returns>
    /// The tenants the subject may act as, in ascending tenant-id order. An empty
    /// list when the subject administers no tenant. The returned list is a cached,
    /// immutable projection of the snapshot; callers must not mutate it.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="subjectId"/> is <c>null</c>.</exception>
    IReadOnlyList<TenantId> ResolveAllowedTenants(string subjectId);

    /// <summary>
    /// Validates whether <paramref name="subjectId"/> may act as the active tenant
    /// <paramref name="activeTenant"/>: the tenant must be registered and active,
    /// and the subject must be one of its tenant-admin subjects (or, while delegated
    /// tenant access administration is enabled, an exact admin or member entry).
    /// Groups are not considered; see
    /// <see cref="ValidateActiveTenant(string, IReadOnlyCollection{string}, TenantId)"/>.
    /// </summary>
    /// <param name="subjectId">The caller subject id. Must not be <c>null</c>.</param>
    /// <param name="activeTenant">The candidate active tenant.</param>
    /// <returns>An allow decision, or a denial carrying the reason.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="subjectId"/> is <c>null</c>.</exception>
    TenantAccessDecision ValidateActiveTenant(string subjectId, TenantId activeTenant);

    /// <summary>
    /// Resolves the set of tenants a subject may act as, considering its resolved
    /// transitive groups (<see cref="LatticeSubject.GroupIds"/>): the tenants for
    /// which its id, or any of its groups, is an admin or member entry. While
    /// delegated tenant access administration is disabled
    /// (<see cref="LatticeTenancyOptions.DelegatedAccessAdministrationEnabled"/>)
    /// groups and member entries are ignored and this is exactly
    /// <see cref="ResolveAllowedTenants(string)"/>.
    /// </summary>
    /// <remarks>
    /// The default implementation ignores <paramref name="groupIds"/> and answers
    /// <see cref="ResolveAllowedTenants(string)"/>, so an implementation written
    /// before groups existed keeps its exact-id behaviour.
    /// </remarks>
    /// <param name="subjectId">The caller subject id. Must not be <c>null</c>.</param>
    /// <param name="groupIds">The subject's resolved transitive group ids. Must not be <c>null</c>.</param>
    /// <returns>
    /// The tenants the subject may act as, in ascending tenant-id order and without
    /// duplicates. Callers must not mutate it.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="subjectId"/> or <paramref name="groupIds"/> is <c>null</c>.</exception>
    IReadOnlyList<TenantId> ResolveAllowedTenants(string subjectId, IReadOnlyCollection<string> groupIds)
    {
        ArgumentNullException.ThrowIfNull(groupIds);
        return ResolveAllowedTenants(subjectId);
    }

    /// <summary>
    /// Validates whether a subject may act as the active tenant
    /// <paramref name="activeTenant"/>, considering its resolved transitive groups
    /// (<see cref="LatticeSubject.GroupIds"/>): the tenant must be registered and
    /// active, and the subject's id or any of its groups must be one of its admin or
    /// member entries. While delegated tenant access administration is disabled
    /// (<see cref="LatticeTenancyOptions.DelegatedAccessAdministrationEnabled"/>)
    /// this is exactly <see cref="ValidateActiveTenant(string, TenantId)"/>: the
    /// exact-id admin check, with groups and member entries ignored.
    /// </summary>
    /// <remarks>
    /// The default implementation ignores <paramref name="groupIds"/> and answers
    /// <see cref="ValidateActiveTenant(string, TenantId)"/>, so an implementation
    /// written before groups existed keeps its exact-id behaviour.
    /// </remarks>
    /// <param name="subjectId">The caller subject id. Must not be <c>null</c>.</param>
    /// <param name="groupIds">The subject's resolved transitive group ids. Must not be <c>null</c>.</param>
    /// <param name="activeTenant">The candidate active tenant.</param>
    /// <returns>An allow decision, or a denial carrying the reason.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="subjectId"/> or <paramref name="groupIds"/> is <c>null</c>.</exception>
    TenantAccessDecision ValidateActiveTenant(string subjectId, IReadOnlyCollection<string> groupIds, TenantId activeTenant)
    {
        ArgumentNullException.ThrowIfNull(groupIds);
        return ValidateActiveTenant(subjectId, activeTenant);
    }

    /// <summary>
    /// Validates whether a subject may read the standing (lifecycle status) of
    /// <paramref name="tenant"/>: a narrow, read-only exception to the active-tenant
    /// fence that lets a suspended tenant's own admins see that it is suspended. It
    /// admits exactly the subjects
    /// <see cref="ValidateActiveTenant(string, IReadOnlyCollection{string}, TenantId)"/>
    /// would admit were the tenant active - the tenant must be registered, and the
    /// subject must be an admin by exact id or, while delegated tenant access
    /// administration is enabled and the tenant is group-aware, a member directly or
    /// through a group - and ignores only the status test. It authorizes reading
    /// the tenant's standing and nothing else: the data plane keeps refusing a
    /// suspended tenant to every subject.
    /// </summary>
    /// <remarks>
    /// The default implementation denies, so an engine written before this member
    /// existed fails closed rather than admitting a status read it never evaluated.
    /// </remarks>
    /// <param name="subjectId">The caller subject id. Must not be <c>null</c>.</param>
    /// <param name="groupIds">The subject's resolved transitive group ids. Must not be <c>null</c>.</param>
    /// <param name="tenant">The tenant whose standing is being read.</param>
    /// <returns>An allow decision, or a denial carrying the reason.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="subjectId"/> or <paramref name="groupIds"/> is <c>null</c>.</exception>
    TenantAccessDecision ValidateTenantStandingRead(string subjectId, IReadOnlyCollection<string> groupIds, TenantId tenant)
    {
        ArgumentNullException.ThrowIfNull(subjectId);
        ArgumentNullException.ThrowIfNull(groupIds);
        return TenantAccessDecision.Deny("This tenant policy engine does not evaluate tenant standing reads.");
    }

    /// <summary>
    /// Resolves whether <paramref name="sourceTenant"/> holds a cross-tenant grant
    /// to perform <paramref name="operation"/> against <paramref name="scope"/> of
    /// <paramref name="targetTenant"/>'s data. A grant matches when the target
    /// tenant issued it to the source tenant, the grant is
    /// <see cref="TenantGrantState.Active"/>, its authorized operations include
    /// the requested one, and its scope covers the requested scope.
    /// </summary>
    /// <remarks>
    /// <b>Only an active grant authorizes.</b> A cross-tenant grant is a two-step
    /// agreement - the granting tenant offers it and the grantee approves it - so
    /// an offered-but-unapproved (<see cref="TenantGrantState.Pending"/>),
    /// declined (<see cref="TenantGrantState.Rejected"/>), or withdrawn
    /// (<see cref="TenantGrantState.Revoked"/>) grant resolves to a denial here.
    /// This method is the single seam at which a grant becomes an allow, and so
    /// the single place that gate is applied. A granting tenant that is not
    /// <see cref="TenantStatus.Active"/> admits no crossing at all: its traffic is
    /// fenced while it is suspended, so its grants authorize nothing until it is
    /// resumed.
    /// </remarks>
    /// <param name="sourceTenant">The tenant requesting access.</param>
    /// <param name="targetTenant">The tenant whose data is being accessed (the granting tenant).</param>
    /// <param name="scope">The scope (tree name or prefix) being accessed. Must not be <c>null</c>.</param>
    /// <param name="operation">The operation being requested.</param>
    /// <returns>An allow decision when the granting tenant is active and holds a matching active grant, or a denial carrying the reason.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="scope"/> is <c>null</c>.</exception>
    TenantAccessDecision ResolveCrossTenantGrant(
        TenantId sourceTenant,
        TenantId targetTenant,
        string scope,
        TenantGrantOperations operation);
}
