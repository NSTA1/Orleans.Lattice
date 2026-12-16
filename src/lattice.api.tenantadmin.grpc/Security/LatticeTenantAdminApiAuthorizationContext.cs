using Grpc.Core;

namespace Orleans.Lattice.Api.TenantAdmin.Grpc;

/// <summary>
/// Identifies which tenant-administration control-API operation an inbound gRPC
/// call invokes. Supplied to
/// <see cref="ILatticeTenantAdminApiAuthorizer.IsAuthorizedAsync"/> so a host can
/// make per-operation decisions (for example allow suspend/resume but deny the
/// destructive delete).
/// </summary>
public enum LatticeTenantAdminApiOperation
{
    /// <summary>The mutating <c>CreateTenant</c> lifecycle RPC.</summary>
    CreateTenant = 0,

    /// <summary>The mutating <c>SuspendTenant</c> lifecycle RPC.</summary>
    SuspendTenant = 1,

    /// <summary>The mutating <c>ResumeTenant</c> lifecycle RPC.</summary>
    ResumeTenant = 2,

    /// <summary>The mutating, destructive <c>DeleteTenant</c> lifecycle RPC (cascades the tenant's trees).</summary>
    DeleteTenant = 3,

    /// <summary>The mutating <c>SetTenantQuotas</c> RPC that authors a tenant's resource quotas.</summary>
    SetTenantQuotas = 4,

    /// <summary>
    /// A tenant-administration control-API method the interceptor does not
    /// recognise (for example a future RPC added without updating the operation
    /// map). Presented to the authorizer so a deny-by-default policy can refuse an
    /// unmapped call rather than have it silently masquerade as a benign call.
    /// </summary>
    Unknown = 5,

    /// <summary>
    /// The mutating, <b>operator-only</b> <c>AuthorizeAllowedRegions</c> RPC that
    /// authors the region set a tenant may place residency in. The facade
    /// authorizes it as cluster-wide admin on the reserved auth policy tree and
    /// denies every non-operator caller; this per-operation value lets a host apply
    /// a coarser transport policy on top.
    /// </summary>
    AuthorizeAllowedRegions = 6,

    /// <summary>
    /// The mutating, <b>operator-or-tenant-admin</b> <c>SetTenantResidency</c> RPC
    /// that moves a tenant into and out of its allowed regions.
    /// </summary>
    SetTenantResidency = 7,

    /// <summary>
    /// The read-only, <b>operator-or-tenant-admin</b> <c>GetTenantRegionStatus</c>
    /// RPC that reports a tenant's per-region residency lifecycle.
    /// </summary>
    GetTenantRegionStatus = 8,

    /// <summary>
    /// The read-only, <b>operator-or-tenant-admin</b> <c>GetTenantQuotaUsage</c>
    /// RPC that reports a tenant's current usage against its quota ceilings. The
    /// facade unifies an unauthorized tenant with an absent one, so a host policy
    /// applied through this value must not reintroduce a distinguishable refusal.
    /// </summary>
    GetTenantQuotaUsage = 9,

    /// <summary>
    /// The read-only, <b>operator-or-tenant-admin</b>
    /// <c>ListTenantAdminSubjects</c> RPC that reports which subjects hold
    /// tenant-admin authority over a tenant.
    /// </summary>
    ListTenantAdminSubjects = 10,

    /// <summary>
    /// The mutating, <b>operator-or-tenant-admin</b> <c>AddTenantAdminSubject</c>
    /// RPC that grants a subject tenant-admin authority over a tenant.
    /// </summary>
    AddTenantAdminSubject = 11,

    /// <summary>
    /// The mutating, <b>operator-or-tenant-admin</b>
    /// <c>RemoveTenantAdminSubject</c> RPC that revokes a subject's tenant-admin
    /// authority over a tenant. The facade refuses the removal of a tenant's last
    /// admin subject.
    /// </summary>
    RemoveTenantAdminSubject = 12,

    /// <summary>
    /// The read-only, <b>operator-or-tenant-admin</b>
    /// <c>ListCrossTenantGrants</c> RPC that reports the cross-tenant grants a
    /// tenant issued and those offered to it.
    /// </summary>
    ListCrossTenantGrants = 13,

    /// <summary>
    /// The mutating, <b>operator-or-admin-of-the-granting-tenant</b>
    /// <c>OfferCrossTenantGrant</c> RPC that offers another tenant access to a
    /// scope of the granting tenant's data. The offer is created pending and
    /// authorizes nothing until the grantee approves it.
    /// </summary>
    OfferCrossTenantGrant = 14,

    /// <summary>
    /// The mutating, <b>operator-or-admin-of-the-grantee-tenant</b>
    /// <c>ApproveCrossTenantGrant</c> RPC that activates a pending grant. This is
    /// the step at which a cross-tenant grant begins to authorize.
    /// </summary>
    ApproveCrossTenantGrant = 15,

    /// <summary>
    /// The mutating, <b>operator-or-admin-of-the-grantee-tenant</b>
    /// <c>RejectCrossTenantGrant</c> RPC that terminally declines a pending grant.
    /// </summary>
    RejectCrossTenantGrant = 16,

    /// <summary>
    /// The mutating, <b>operator-or-admin-of-either-party</b>
    /// <c>RevokeCrossTenantGrant</c> RPC that terminally withdraws an active
    /// grant. Both sides may drive it, so a host policy keyed off this value must
    /// not assume the call comes from the granting tenant.
    /// </summary>
    RevokeCrossTenantGrant = 17,

    /// <summary>The read-only, <b>operator-or-tenant-admin</b> <c>ListTenantGroups</c> RPC (delegated tenant access administration).</summary>
    ListTenantGroups = 18,

    /// <summary>The read-only, <b>operator-or-tenant-admin</b> <c>GetTenantGroup</c> RPC.</summary>
    GetTenantGroup = 19,

    /// <summary>The mutating, <b>operator-or-tenant-admin</b> <c>UpsertTenantGroup</c> RPC.</summary>
    UpsertTenantGroup = 20,

    /// <summary>
    /// The mutating, <b>operator-or-tenant-admin</b> <c>RemoveTenantGroup</c> RPC,
    /// which cascades the group's edges and its entries in the tenant's member set,
    /// admin set and tenant-tier rules.
    /// </summary>
    RemoveTenantGroup = 21,

    /// <summary>The read-only, <b>operator-or-tenant-admin</b> <c>ListTenantGroupMembers</c> RPC.</summary>
    ListTenantGroupMembers = 22,

    /// <summary>The mutating, <b>operator-or-tenant-admin</b> <c>AddTenantGroupMember</c> RPC.</summary>
    AddTenantGroupMember = 23,

    /// <summary>The mutating, <b>operator-or-tenant-admin</b> <c>RemoveTenantGroupMember</c> RPC.</summary>
    RemoveTenantGroupMember = 24,

    /// <summary>The read-only, <b>operator-or-tenant-admin</b> <c>ListTenantMembers</c> RPC.</summary>
    ListTenantMembers = 25,

    /// <summary>The mutating, <b>operator-or-tenant-admin</b> <c>AddTenantMember</c> RPC.</summary>
    AddTenantMember = 26,

    /// <summary>The mutating, <b>operator-or-tenant-admin</b> <c>RemoveTenantMember</c> RPC.</summary>
    RemoveTenantMember = 27,

    /// <summary>The read-only, <b>operator-or-tenant-admin</b> <c>ResolveTenantSubject</c> RPC.</summary>
    ResolveTenantSubject = 28,

    /// <summary>The mutating, <b>operator-or-tenant-admin</b> <c>PutTenantRule</c> RPC that authors a tenant-tier rule.</summary>
    PutTenantRule = 29,

    /// <summary>The read-only, <b>operator-or-tenant-admin</b> <c>GetTenantRule</c> RPC.</summary>
    GetTenantRule = 30,

    /// <summary>The mutating, <b>operator-or-tenant-admin</b> <c>RemoveTenantRule</c> RPC.</summary>
    RemoveTenantRule = 31,

    /// <summary>The read-only, <b>operator-or-tenant-admin</b> <c>ListTenantRules</c> RPC.</summary>
    ListTenantRules = 32,

    /// <summary>The read-only, <b>operator-or-tenant-admin</b> <c>ExplainTenantAccess</c> RPC.</summary>
    ExplainTenantAccess = 33,

    /// <summary>The read-only, <b>operator-or-tenant-admin</b> <c>GetTenantEffectivePermissions</c> RPC.</summary>
    GetTenantEffectivePermissions = 34,

    /// <summary>
    /// The read-only, <b>operator-or-tenant-admin</b> <c>GetTenantAccessPosture</c>
    /// RPC, the one delegated tenant access RPC that answers while the feature is
    /// disabled.
    /// </summary>
    GetTenantAccessPosture = 35,

    /// <summary>The mutating operator-only <c>AdvanceTenantRegion</c> RPC.</summary>
    AdvanceTenantRegion = 36,

    /// <summary>
    /// The read-only, <b>operator-or-tenant-admin</b> <c>ListTenantAudit</c> RPC,
    /// which reads one page of a tenant's admin audit trail.
    /// </summary>
    ListTenantAudit = 37,

    /// <summary>
    /// The read-only, <b>operator-or-tenant-admin</b> <c>GetTenantGroupHistory</c>
    /// RPC, which reads one page of the change history of one of a tenant's groups.
    /// </summary>
    GetTenantGroupHistory = 38,

    /// <summary>
    /// The read-only, <b>operator-or-tenant-admin</b> <c>GetTenantRuleHistory</c>
    /// RPC, which reads one page of the change history of one of a tenant's rules.
    /// </summary>
    GetTenantRuleHistory = 39,
}

/// <summary>
/// Describes an inbound tenant-administration control-API gRPC call to
/// <see cref="ILatticeTenantAdminApiAuthorizer.IsAuthorizedAsync"/>. Carries the
/// <see cref="Operation"/> being invoked, an optional <see cref="TargetId"/> (the
/// tenant id the call targets), and the underlying gRPC
/// <see cref="ServerCallContext"/> for header / identity / peer inspection.
/// </summary>
public readonly struct LatticeTenantAdminApiAuthorizationContext
{
    /// <summary>Initialises the authorization context.</summary>
    /// <param name="call">The underlying gRPC server call context.</param>
    /// <param name="operation">The tenant-administration control-API operation being invoked.</param>
    /// <param name="targetId">
    /// The tenant id the call targets, or <see langword="null"/> for operations
    /// that are not scoped to a single tenant.
    /// </param>
    public LatticeTenantAdminApiAuthorizationContext(
        ServerCallContext call,
        LatticeTenantAdminApiOperation operation,
        string? targetId)
    {
        ArgumentNullException.ThrowIfNull(call);
        Call = call;
        Operation = operation;
        TargetId = targetId;
    }

    /// <summary>The underlying gRPC server call context (headers, deadline, peer).</summary>
    public ServerCallContext Call { get; }

    /// <summary>The tenant-administration control-API operation being invoked.</summary>
    public LatticeTenantAdminApiOperation Operation { get; }

    /// <summary>
    /// The tenant id the call targets, or <see langword="null"/> for operations
    /// that are not scoped to a single tenant. For a cross-tenant grant operation,
    /// which names two tenants, this is the <b>granting</b> tenant - the one whose
    /// record holds the grant. The tenant-admin authority a grant operation
    /// actually requires differs per operation (the grantee's, to approve or
    /// reject; either party's, to revoke), so a host policy keyed off this value
    /// is a coarse filter on top of the facade's own fail-closed gate, never a
    /// substitute for it.
    /// </summary>
    public string? TargetId { get; }
}
