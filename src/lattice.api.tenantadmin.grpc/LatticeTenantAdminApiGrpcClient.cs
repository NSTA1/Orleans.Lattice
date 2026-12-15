using Grpc.Core;
using Orleans.Lattice.Api.TenantAdmin;

namespace Orleans.Lattice.Api.TenantAdmin.Grpc;

/// <summary>
/// Strongly-typed client for the tenant-administration control-API gRPC surface.
/// Wraps a gRPC <see cref="CallInvoker"/> and the code-first method definitions,
/// re-exposing the full transport-agnostic <see cref="ILatticeTenantAdmin"/> facade
/// surface over the wire - the four tenant lifecycle operations (create, suspend,
/// resume, and delete with tree cascade) alongside the unauthenticated auth-scheme
/// discovery RPC - plus the three <see cref="ILatticeTenantRegionAdmin"/>
/// region-residency operations (authorize allowed regions, set residency, read
/// per-region status) and the three <see cref="ILatticeTenantAccessAdmin"/>
/// admin-subject operations (list, add, remove). It also implements the delegated
/// tenant access contracts <see cref="ILatticeTenantDirectoryAdmin"/> and
/// <see cref="ILatticeTenantPolicyAdmin"/> directly, and the tenant-scoped audit
/// reader <see cref="ILatticeTenantAuditLog"/>, so a remote management surface
/// binds to those interfaces with no adapter. A management surface (dashboard,
/// CLI) consumes the API through this client rather than hand-rolling channel
/// calls.
/// </summary>
/// <remarks>
/// The client carries no transport policy of its own: address, TLS, retries,
/// deadlines, and call credentials are configured on the <see cref="CallInvoker"/>
/// / <c>GrpcChannel</c> the caller supplies. Build one with
/// <see cref="Create(CallInvoker, IServiceProvider)"/>, passing a service provider
/// that has Orleans serialization registered (<c>AddSerializer()</c>) so the wire
/// marshallers match the server exactly. Every operation flows through the single
/// <see cref="CallInvoker"/> seam, so the client can adopt region-aware call
/// routing without restructuring.
/// </remarks>
public sealed partial class LatticeTenantAdminApiGrpcClient
{
    private readonly CallInvoker _invoker;
    private readonly LatticeTenantAdminGrpcMethods _methods;

    internal LatticeTenantAdminApiGrpcClient(CallInvoker invoker, LatticeTenantAdminGrpcMethods methods)
    {
        _invoker = invoker ?? throw new ArgumentNullException(nameof(invoker));
        _methods = methods ?? throw new ArgumentNullException(nameof(methods));
    }

    /// <summary>
    /// Creates a client over <paramref name="callInvoker"/>, building the wire
    /// marshallers from the Orleans serializers resolved out of
    /// <paramref name="serializerProvider"/>.
    /// </summary>
    /// <param name="callInvoker">
    /// The gRPC call invoker, typically <c>channel.CreateCallInvoker()</c>.
    /// </param>
    /// <param name="serializerProvider">
    /// A service provider with Orleans serialization registered
    /// (<c>AddSerializer()</c>), used to resolve the per-message serializers.
    /// </param>
    /// <returns>A ready-to-use client.</returns>
    /// <exception cref="ArgumentNullException">Any argument is <c>null</c>.</exception>
    public static LatticeTenantAdminApiGrpcClient Create(CallInvoker callInvoker, IServiceProvider serializerProvider)
    {
        ArgumentNullException.ThrowIfNull(callInvoker);
        ArgumentNullException.ThrowIfNull(serializerProvider);

        return new LatticeTenantAdminApiGrpcClient(
            callInvoker,
            LatticeTenantAdminGrpcMethods.FromServiceProvider(serializerProvider));
    }

    /// <summary>
    /// Reads the endpoint's advertised auth schemes. Unauthenticated: this RPC is
    /// exempt from the server's authorization interceptor, so a client can learn
    /// how to sign in before it holds any credential.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The advertised auth schemes, in the server's preference order.</returns>
    public async Task<IReadOnlyList<AuthSchemeDescriptor>> GetAuthSchemeAsync(CancellationToken cancellationToken = default)
    {
        var response = await UnaryAsync(
            _methods.GetAuthScheme,
            new AuthSchemeAdvertisementRequest(),
            cancellationToken).ConfigureAwait(false);
        return response.Schemes;
    }

    /// <summary>
    /// Creates a new active tenant with the given id, seeding its tenant-admin
    /// subjects. Requires the caller to be authorized to administer tenants; fails
    /// closed otherwise.
    /// </summary>
    /// <remarks>
    /// Tenant visibility on the read-only self-service surface resolves from
    /// admin-subject membership, so a tenant created with no admin subjects is
    /// invisible to list and get. Passing <c>null</c> or an empty
    /// <paramref name="adminSubjects"/> asks the server to seed the calling
    /// subject, so a create followed by a read-back works out of the box; a
    /// non-empty collection overrides that default outright.
    /// </remarks>
    /// <param name="tenantId">The tenant id to create. Must not be <c>null</c> or empty.</param>
    /// <param name="adminSubjects">The tenant-admin subject ids to seed, or <c>null</c> / empty to seed the calling subject.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The result of the creation, carrying the created tenant's id, status, and seeded admin subjects.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    public Task<TenantCreationResult> CreateTenantAsync(
        string tenantId,
        IReadOnlyCollection<string>? adminSubjects = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        return UnaryAsync(
            _methods.CreateTenant,
            new TenantAdminCreateRequest
            {
                TenantId = tenantId,
                AdminSubjects = adminSubjects is null ? [] : [.. adminSubjects],
            },
            cancellationToken);
    }

    /// <summary>
    /// Suspends an existing tenant. A suspended tenant's trees remain intact but
    /// its data-plane operations are refused until it is resumed. Requires the
    /// caller to be authorized to administer tenants; fails closed otherwise.
    /// </summary>
    /// <param name="tenantId">The tenant id to suspend. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The result of the transition, indicating whether the status changed.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    public Task<TenantStatusChangeResult> SuspendTenantAsync(string tenantId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        return UnaryAsync(_methods.SuspendTenant, new TenantAdminTenantRequest { TenantId = tenantId }, cancellationToken);
    }

    /// <summary>
    /// Resumes a suspended tenant, returning it to the active state. Requires the
    /// caller to be authorized to administer tenants; fails closed otherwise.
    /// </summary>
    /// <param name="tenantId">The tenant id to resume. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The result of the transition, indicating whether the status changed.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    public Task<TenantStatusChangeResult> ResumeTenantAsync(string tenantId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        return UnaryAsync(_methods.ResumeTenant, new TenantAdminTenantRequest { TenantId = tenantId }, cancellationToken);
    }

    /// <summary>
    /// Deletes a tenant, cascading the removal of all trees the tenant owns. This
    /// is destructive and irreversible. Requires the caller to be authorized to
    /// administer tenants; fails closed otherwise.
    /// </summary>
    /// <param name="tenantId">The tenant id to delete. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The result of the deletion, carrying the number of trees removed.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    public Task<TenantDeletionResult> DeleteTenantAsync(string tenantId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        return UnaryAsync(_methods.DeleteTenant, new TenantAdminTenantRequest { TenantId = tenantId }, cancellationToken);
    }

    /// <summary>
    /// Authors a tenant's resource quotas and burst allowance, replacing whatever
    /// quotas the tenant currently carries. This is the control-plane surface for
    /// per-tenant capacity governance. Requires the caller to be authorized to
    /// administer tenants; fails closed otherwise.
    /// </summary>
    /// <param name="tenantId">The tenant id whose quotas to author. Must not be <c>null</c> or empty.</param>
    /// <param name="quotas">The quotas to apply. <see cref="TenantQuotasDescriptor.BurstPercent"/> and every bounded ceiling must be non-negative.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The update result, carrying the quotas now in effect for the tenant.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    public Task<TenantQuotasUpdateResult> SetTenantQuotasAsync(
        string tenantId, TenantQuotasDescriptor quotas, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        return UnaryAsync(
            _methods.SetTenantQuotas,
            new TenantAdminSetQuotasRequest { TenantId = tenantId, Quotas = quotas },
            cancellationToken);
    }

    /// <summary>
    /// Authorizes a tenant's allowed region set, replacing it with exactly
    /// <paramref name="allowedRegions"/>: absent regions are revoked. An
    /// <b>operator</b> action - the server authorizes it as cluster-wide admin on
    /// the reserved auth policy tree and denies every non-operator caller
    /// regardless of the data-plane default effect. Revoking a region the tenant is
    /// still resident in is refused with <c>FailedPrecondition</c>.
    /// </summary>
    /// <param name="tenantId">The tenant id whose allowed set to author. Must not be <c>null</c> or empty.</param>
    /// <param name="allowedRegions">The complete desired allowed region set. Must not be <c>null</c>.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The authorization result with the resulting allowed region ids.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="allowedRegions"/> is <c>null</c>.</exception>
    public Task<TenantRegionAuthorizationResult> AuthorizeAllowedRegionsAsync(
        string tenantId, IReadOnlyCollection<string> allowedRegions, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        ArgumentNullException.ThrowIfNull(allowedRegions);

        return UnaryAsync(
            _methods.AuthorizeAllowedRegions,
            new TenantAdminRegionSetRequest { TenantId = tenantId, Regions = [.. allowedRegions] },
            cancellationToken);
    }

    /// <summary>
    /// Sets a tenant's residency set within its allowed regions, replacing it with
    /// exactly <paramref name="residencyRegions"/>: newly-listed regions begin
    /// adding, and currently-resident regions absent from the set begin draining. A
    /// <b>tenant-admin</b> action - the server authorizes the caller as the platform
    /// operator <b>or</b> a live admin subject on the tenant record. A region
    /// outside the allowed set, and a change that would remove the last resident
    /// region, are both refused with <c>FailedPrecondition</c>. So is a drain that
    /// would strand tenant trees not enrolled for replication; use the overload taking
    /// <c>allowStrandingUnenrolledTrees</c> to drain anyway.
    /// </summary>
    /// <param name="tenantId">The tenant id whose residency to author. Must not be <c>null</c> or empty.</param>
    /// <param name="residencyRegions">The complete desired residency set. Must not be <c>null</c>.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The residency-change result with the added, removed, and resulting regions.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="residencyRegions"/> is <c>null</c>.</exception>
    public Task<TenantResidencyChangeResult> SetTenantResidencyAsync(
        string tenantId, IReadOnlyCollection<string> residencyRegions, CancellationToken cancellationToken = default)
        => SetTenantResidencyAsync(tenantId, residencyRegions, allowStrandingUnenrolledTrees: false, cancellationToken);

    /// <summary>
    /// Sets a tenant's residency set, optionally acknowledging that draining a region
    /// strands tenant trees that are not enrolled for replication. With
    /// <paramref name="allowStrandingUnenrolledTrees"/> <see langword="false"/> this is
    /// identical to the overload without it.
    /// </summary>
    /// <param name="tenantId">The tenant id whose residency to author. Must not be <c>null</c> or empty.</param>
    /// <param name="residencyRegions">The complete desired residency set. Must not be <c>null</c>.</param>
    /// <param name="allowStrandingUnenrolledTrees">
    /// <see langword="true"/> to drain even though unenrolled tenant trees are left with
    /// no resident region serving them.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The residency-change result with the added, removed, and resulting regions.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="residencyRegions"/> is <c>null</c>.</exception>
    public Task<TenantResidencyChangeResult> SetTenantResidencyAsync(
        string tenantId,
        IReadOnlyCollection<string> residencyRegions,
        bool allowStrandingUnenrolledTrees,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        ArgumentNullException.ThrowIfNull(residencyRegions);

        return UnaryAsync(
            _methods.SetTenantResidency,
            new TenantAdminRegionSetRequest
            {
                TenantId = tenantId,
                Regions = [.. residencyRegions],
                AllowStrandingUnenrolledTrees = allowStrandingUnenrolledTrees,
            },
            cancellationToken);
    }

    /// <summary>
    /// Reads a tenant's per-region residency status: one row per region that is
    /// either allowed or carries a non-<c>None</c> status, ordered by region id.
    /// Read-only, and a <b>tenant-admin</b> action - the server authorizes the caller
    /// as the platform operator <b>or</b> a live admin subject on the tenant record.
    /// </summary>
    /// <param name="tenantId">The tenant id to report on. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The per-region status report.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    public Task<TenantRegionStatusReport> GetTenantRegionStatusAsync(
        string tenantId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        return UnaryAsync(
            _methods.GetTenantRegionStatus,
            new TenantAdminTenantRequest { TenantId = tenantId },
            cancellationToken);
    }

    /// <summary>
    /// Advances one lifecycle step for a tenant region. This operator-only
    /// override requires explicit acknowledgement that the tenant's data is
    /// already present in the target region.
    /// </summary>
    /// <param name="tenantId">The tenant id. Must not be null or empty.</param>
    /// <param name="regionId">The region id. Must not be null or empty.</param>
    /// <param name="acknowledgeDataInPlace">Must be true to acknowledge that data is already present.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The updated region status report.</returns>
    public Task<TenantRegionStatusReport> AdvanceTenantRegionAsync(
        string tenantId, string regionId, bool acknowledgeDataInPlace, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        ArgumentException.ThrowIfNullOrEmpty(regionId);
        return UnaryAsync(
            _methods.AdvanceTenantRegion,
            new TenantAdminRegionSetRequest
            {
                TenantId = tenantId,
                RegionId = regionId,
                AcknowledgeDataInPlace = acknowledgeDataInPlace,
            },
            cancellationToken);
    }

    /// <summary>
    /// Reads a tenant's current usage against its quota ceilings: per dimension the
    /// consumption, the steady-state ceiling, the burst-adjusted admission ceiling,
    /// and the live and accrued overage, qualified by the enforcement scope the
    /// figures were read under. Read-only, and a <b>tenant-admin</b> action - the
    /// server authorizes the caller as the platform operator <b>or</b> a live admin
    /// subject on the tenant record, and answers <c>NotFound</c> both when the
    /// tenant does not exist and when the caller may not read it, so the call can
    /// never be used to probe for tenant existence.
    /// </summary>
    /// <param name="tenantId">The tenant id to report on. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The tenant's usage-against-quota report.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    public Task<TenantQuotaUsageReport> GetTenantQuotaUsageAsync(
        string tenantId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        return UnaryAsync(
            _methods.GetTenantQuotaUsage,
            new TenantAdminTenantRequest { TenantId = tenantId },
            cancellationToken);
    }

    /// <summary>
    /// Lists the subjects that hold tenant-admin authority over a tenant, in
    /// ordinal order. Read-only, and a <b>tenant-admin</b> action - the server
    /// authorizes the caller as the platform operator <b>or</b> a live admin
    /// subject on the tenant record, and answers a non-operator caller naming a
    /// tenant it does not administer with <c>PermissionDenied</c> rather than
    /// <c>NotFound</c>, so tenant existence cannot be probed.
    /// </summary>
    /// <param name="tenantId">The tenant id whose admin subjects to list. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The tenant's live admin-subject set.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    public Task<TenantAdminSubjectReport> ListTenantAdminSubjectsAsync(
        string tenantId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        return UnaryAsync(
            _methods.ListTenantAdminSubjects,
            new TenantAdminTenantRequest { TenantId = tenantId },
            cancellationToken);
    }

    /// <summary>
    /// Grants <paramref name="subjectId"/> tenant-admin authority over
    /// <paramref name="tenantId"/>. A <b>tenant-admin</b> action - the server
    /// authorizes the caller as the platform operator <b>or</b> a live admin
    /// subject on the tenant record. Idempotent: granting an existing member
    /// reports <see cref="TenantAdminSubjectChangeResult.Changed"/>
    /// <see langword="false"/>. The reserved default tenant is refused with
    /// <c>FailedPrecondition</c>.
    /// </summary>
    /// <param name="tenantId">The tenant id to grant authority over. Must not be <c>null</c> or empty.</param>
    /// <param name="subjectId">The subject id to grant tenant-admin authority to. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The change result, carrying the resulting admin-subject set.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> or <paramref name="subjectId"/> is <c>null</c> or empty.</exception>
    public Task<TenantAdminSubjectChangeResult> AddTenantAdminSubjectAsync(
        string tenantId, string subjectId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        ArgumentException.ThrowIfNullOrEmpty(subjectId);
        return UnaryAsync(
            _methods.AddTenantAdminSubject,
            new TenantAdminSubjectRequest { TenantId = tenantId, SubjectId = subjectId },
            cancellationToken);
    }

    /// <summary>
    /// Revokes <paramref name="subjectId"/>'s tenant-admin authority over
    /// <paramref name="tenantId"/>. A <b>tenant-admin</b> action - the server
    /// authorizes the caller as the platform operator <b>or</b> a live admin
    /// subject on the tenant record. Idempotent: revoking a non-member reports
    /// <see cref="TenantAdminSubjectChangeResult.Changed"/> <see langword="false"/>.
    /// Removing the tenant's last admin subject, and any mutation of the reserved
    /// default tenant, are refused with <c>FailedPrecondition</c>.
    /// </summary>
    /// <param name="tenantId">The tenant id to revoke authority over. Must not be <c>null</c> or empty.</param>
    /// <param name="subjectId">The subject id to revoke tenant-admin authority from. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The change result, carrying the resulting admin-subject set.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> or <paramref name="subjectId"/> is <c>null</c> or empty.</exception>
    public Task<TenantAdminSubjectChangeResult> RemoveTenantAdminSubjectAsync(
        string tenantId, string subjectId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        ArgumentException.ThrowIfNullOrEmpty(subjectId);
        return UnaryAsync(
            _methods.RemoveTenantAdminSubject,
            new TenantAdminSubjectRequest { TenantId = tenantId, SubjectId = subjectId },
            cancellationToken);
    }

    /// <summary>
    /// Lists <paramref name="tenantId"/>'s cross-tenant grants in both directions
    /// - those it issued and those offered to it. A <b>tenant-admin</b> action -
    /// the server authorizes the caller as the platform operator <b>or</b> a live
    /// admin subject on that tenant record. Read-only.
    /// </summary>
    /// <param name="tenantId">The tenant id whose grants to list. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The tenant's issued and received grants, in every lifecycle state.</returns>
    /// <exception cref="ArgumentException"><paramref name="tenantId"/> is <c>null</c> or empty.</exception>
    public Task<TenantGrantReport> ListCrossTenantGrantsAsync(
        string tenantId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenantId);
        return UnaryAsync(
            _methods.ListCrossTenantGrants,
            new TenantAdminTenantRequest { TenantId = tenantId },
            cancellationToken);
    }

    /// <summary>
    /// Offers a cross-tenant grant from <paramref name="granterTenantId"/> to
    /// <paramref name="granteeTenantId"/>, creating it <b>pending</b>. A
    /// <b>tenant-admin</b> action on the <em>granting</em> tenant - the server
    /// authorizes the caller as the platform operator <b>or</b> a live admin
    /// subject of that tenant. The grant authorizes nothing until the grantee
    /// approves it. Offering new terms over a live, already-approved grant is
    /// refused with <c>FailedPrecondition</c>.
    /// </summary>
    /// <param name="granterTenantId">The tenant offering a scope of its own data. Must not be <c>null</c> or empty.</param>
    /// <param name="granteeTenantId">The tenant the grant is offered to. Must not be <c>null</c> or empty.</param>
    /// <param name="scope">The scope of the granting tenant's data the grant covers. Must not be <c>null</c> or empty.</param>
    /// <param name="operations">The operations the grant will authorize once active.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The change result, carrying the pending grant as committed.</returns>
    /// <exception cref="ArgumentException">A tenant id or <paramref name="scope"/> is <c>null</c> or empty.</exception>
    public Task<TenantGrantChangeResult> OfferCrossTenantGrantAsync(
        string granterTenantId,
        string granteeTenantId,
        string scope,
        TenantGrantAccess operations,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(granterTenantId);
        ArgumentException.ThrowIfNullOrEmpty(granteeTenantId);
        ArgumentException.ThrowIfNullOrEmpty(scope);
        return UnaryAsync(
            _methods.OfferCrossTenantGrant,
            new TenantAdminGrantOfferRequest
            {
                GranterTenantId = granterTenantId,
                GranteeTenantId = granteeTenantId,
                Scope = scope,
                Operations = operations,
            },
            cancellationToken);
    }

    /// <summary>
    /// Approves a pending cross-tenant grant so it begins to authorize. A
    /// <b>tenant-admin</b> action on the <em>grantee</em> tenant - the server
    /// authorizes the caller as the platform operator <b>or</b> a live admin
    /// subject of that tenant, so an admin of the granting tenant cannot approve
    /// its own offer. Idempotent on an already-active grant; a grant that is not
    /// pending is refused with <c>FailedPrecondition</c>, and an unoffered grant
    /// with <c>NotFound</c>.
    /// </summary>
    /// <param name="granterTenantId">The tenant that offered the grant. Must not be <c>null</c> or empty.</param>
    /// <param name="granteeTenantId">The tenant the grant was offered to, whose admin authority this call requires. Must not be <c>null</c> or empty.</param>
    /// <param name="scope">The scope the grant covers. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The change result, carrying the grant as committed.</returns>
    /// <exception cref="ArgumentException">A tenant id or <paramref name="scope"/> is <c>null</c> or empty.</exception>
    public Task<TenantGrantChangeResult> ApproveCrossTenantGrantAsync(
        string granterTenantId,
        string granteeTenantId,
        string scope,
        CancellationToken cancellationToken = default)
        => GrantTransitionAsync(
            _methods.ApproveCrossTenantGrant, granterTenantId, granteeTenantId, scope, cancellationToken);

    /// <summary>
    /// Declines a pending cross-tenant grant, closing it terminally. A
    /// <b>tenant-admin</b> action on the <em>grantee</em> tenant. Idempotent on an
    /// already-rejected grant; a grant that is not pending is refused with
    /// <c>FailedPrecondition</c>, and an unoffered grant with <c>NotFound</c>.
    /// </summary>
    /// <param name="granterTenantId">The tenant that offered the grant. Must not be <c>null</c> or empty.</param>
    /// <param name="granteeTenantId">The tenant the grant was offered to, whose admin authority this call requires. Must not be <c>null</c> or empty.</param>
    /// <param name="scope">The scope the grant covers. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The change result, carrying the grant as committed.</returns>
    /// <exception cref="ArgumentException">A tenant id or <paramref name="scope"/> is <c>null</c> or empty.</exception>
    public Task<TenantGrantChangeResult> RejectCrossTenantGrantAsync(
        string granterTenantId,
        string granteeTenantId,
        string scope,
        CancellationToken cancellationToken = default)
        => GrantTransitionAsync(
            _methods.RejectCrossTenantGrant, granterTenantId, granteeTenantId, scope, cancellationToken);

    /// <summary>
    /// Withdraws an active cross-tenant grant, closing it terminally. A
    /// <b>tenant-admin</b> action on <em>either</em> party - the server authorizes
    /// the caller as the platform operator <b>or</b> a live admin subject of the
    /// granting or the grantee tenant, so neither side is trapped in the
    /// agreement. Idempotent on an already-revoked grant; a grant that is not
    /// active is refused with <c>FailedPrecondition</c>.
    /// </summary>
    /// <param name="granterTenantId">The tenant that offered the grant. Must not be <c>null</c> or empty.</param>
    /// <param name="granteeTenantId">The tenant the grant was offered to. Must not be <c>null</c> or empty.</param>
    /// <param name="scope">The scope the grant covers. Must not be <c>null</c> or empty.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The change result, carrying the grant as committed.</returns>
    /// <exception cref="ArgumentException">A tenant id or <paramref name="scope"/> is <c>null</c> or empty.</exception>
    public Task<TenantGrantChangeResult> RevokeCrossTenantGrantAsync(
        string granterTenantId,
        string granteeTenantId,
        string scope,
        CancellationToken cancellationToken = default)
        => GrantTransitionAsync(
            _methods.RevokeCrossTenantGrant, granterTenantId, granteeTenantId, scope, cancellationToken);

    /// <summary>
    /// Validates and issues one of the three grant-lifecycle transitions, which
    /// share a request shape because all three address an existing agreement
    /// rather than define one.
    /// </summary>
    private Task<TenantGrantChangeResult> GrantTransitionAsync(
        Method<TenantAdminGrantRequest, TenantGrantChangeResult> method,
        string granterTenantId,
        string granteeTenantId,
        string scope,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(granterTenantId);
        ArgumentException.ThrowIfNullOrEmpty(granteeTenantId);
        ArgumentException.ThrowIfNullOrEmpty(scope);
        return UnaryAsync(
            method,
            new TenantAdminGrantRequest
            {
                GranterTenantId = granterTenantId,
                GranteeTenantId = granteeTenantId,
                Scope = scope,
            },
            cancellationToken);
    }

    private async Task<TResponse> UnaryAsync<TRequest, TResponse>(
        Method<TRequest, TResponse> method,
        TRequest request,
        CancellationToken cancellationToken)
        where TRequest : class
        where TResponse : class
    {
        ArgumentNullException.ThrowIfNull(request);

        using var call = _invoker.AsyncUnaryCall(
            method,
            host: null,
            new CallOptions(cancellationToken: cancellationToken),
            request);

        return await call.ResponseAsync.ConfigureAwait(false);
    }
}
