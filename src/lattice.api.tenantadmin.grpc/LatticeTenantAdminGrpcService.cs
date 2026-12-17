using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Api.TenantAdmin;
using Orleans.Runtime;

namespace Orleans.Lattice.Api.TenantAdmin.Grpc;

/// <summary>
/// Abstract base for the tenant-administration control-API gRPC service. Carries
/// the <see cref="BindServiceMethodAttribute"/> that <c>Grpc.AspNetCore</c>
/// reflects against to discover and register the unary RPCs (the four tenant
/// lifecycle operations and <c>GetAuthScheme</c>).
/// </summary>
/// <remarks>
/// The base/derived split mirrors the codegen shape <c>Grpc.Tools</c> produces
/// for a <c>.proto</c> service: the base type bears the binding metadata the
/// binder discovers, and the derived type is the concrete implementation resolved
/// from DI per request. <c>Grpc.AspNetCore</c> calls
/// <see cref="LatticeTenantAdminGrpcServiceBase.BindService"/> once at startup
/// with a <see langword="null"/> instance to record method metadata, then
/// resolves the actual instance per request.
/// </remarks>
[BindServiceMethod(typeof(LatticeTenantAdminGrpcServiceBase), nameof(BindService))]
internal abstract partial class LatticeTenantAdminGrpcServiceBase
{
    /// <summary>Creates a new active tenant. Implemented in <see cref="LatticeTenantAdminGrpcService"/>.</summary>
    public abstract Task<TenantCreationResult> CreateTenant(TenantAdminCreateRequest request, ServerCallContext context);

    /// <summary>Suspends an existing tenant. Implemented in <see cref="LatticeTenantAdminGrpcService"/>.</summary>
    public abstract Task<TenantStatusChangeResult> SuspendTenant(TenantAdminTenantRequest request, ServerCallContext context);

    /// <summary>Resumes a suspended tenant. Implemented in <see cref="LatticeTenantAdminGrpcService"/>.</summary>
    public abstract Task<TenantStatusChangeResult> ResumeTenant(TenantAdminTenantRequest request, ServerCallContext context);

    /// <summary>Deletes a tenant, cascading its trees. Implemented in <see cref="LatticeTenantAdminGrpcService"/>.</summary>
    public abstract Task<TenantDeletionResult> DeleteTenant(TenantAdminTenantRequest request, ServerCallContext context);

    /// <summary>Authors a tenant's resource quotas. Implemented in <see cref="LatticeTenantAdminGrpcService"/>.</summary>
    public abstract Task<TenantQuotasUpdateResult> SetTenantQuotas(TenantAdminSetQuotasRequest request, ServerCallContext context);

    /// <summary>
    /// Returns the endpoint's advertised auth schemes. Unauthenticated: this RPC
    /// is exempt from the authorization interceptor so a client can learn how to
    /// sign in before it holds any credential. Implemented in
    /// <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<AuthSchemeAdvertisement> GetAuthScheme(AuthSchemeAdvertisementRequest request, ServerCallContext context);

    /// <summary>
    /// Reports the caller's current tenant. Read-only self-service: this RPC is
    /// exempt from the tenant-admin authorization interceptor and defers to the
    /// facade's own fail-closed per-caller scoping. Implemented in
    /// <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantDescriptor> GetCurrentTenant(TenantSelfCurrentRequest request, ServerCallContext context);

    /// <summary>
    /// Lists the tenants the caller is authorized to see. Read-only self-service:
    /// this RPC is exempt from the tenant-admin authorization interceptor and defers
    /// to the facade's own fail-closed per-caller scoping. Implemented in
    /// <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantSelfDescriptorList> ListAccessibleTenants(TenantSelfListRequest request, ServerCallContext context);

    /// <summary>
    /// Reads the read-only status of one tenant the caller may see. Read-only
    /// self-service: this RPC is exempt from the tenant-admin authorization
    /// interceptor and defers to the facade's own fail-closed per-caller scoping
    /// (an unseeable tenant is indistinguishable from an absent one). Implemented in
    /// <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantStatusReport> GetTenant(TenantAdminTenantRequest request, ServerCallContext context);

    /// <summary>
    /// Authorizes a tenant's allowed region set. An <b>operator-only</b> action:
    /// the facade authorizes it as cluster-wide admin on the reserved auth policy
    /// tree, independent of the data-plane default effect. Implemented in
    /// <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantRegionAuthorizationResult> AuthorizeAllowedRegions(TenantAdminRegionSetRequest request, ServerCallContext context);

    /// <summary>
    /// Sets a tenant's residency set within its allowed regions. An
    /// <b>operator-or-tenant-admin</b> action, enforced fail-closed by the facade.
    /// Implemented in <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantResidencyChangeResult> SetTenantResidency(TenantAdminRegionSetRequest request, ServerCallContext context);

    /// <summary>
    /// Reads a tenant's per-region residency status. Read-only, and an
    /// <b>operator-or-tenant-admin</b> action enforced fail-closed by the facade.
    /// Implemented in <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantRegionStatusReport> GetTenantRegionStatus(TenantAdminTenantRequest request, ServerCallContext context);

    /// <summary>Advances one tenant-region lifecycle step after operator acknowledgement.</summary>
    public abstract Task<TenantRegionStatusReport> AdvanceTenantRegion(TenantAdminRegionSetRequest request, ServerCallContext context);

    /// <summary>
    /// Reads a tenant's current usage against its quota ceilings. Read-only, and an
    /// <b>operator-or-tenant-admin</b> action enforced fail-closed by the facade
    /// (an unauthorized tenant is indistinguishable from an absent one).
    /// Implemented in <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantQuotaUsageReport> GetTenantQuotaUsage(TenantAdminTenantRequest request, ServerCallContext context);

    /// <summary>
    /// Lists a tenant's live tenant-admin subjects. Read-only, and an
    /// <b>operator-or-tenant-admin</b> action enforced fail-closed by the facade.
    /// Implemented in <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantAdminSubjectReport> ListTenantAdminSubjects(TenantAdminTenantRequest request, ServerCallContext context);

    /// <summary>
    /// Grants a subject tenant-admin authority over a tenant. An
    /// <b>operator-or-tenant-admin</b> action, enforced fail-closed by the facade.
    /// Implemented in <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantAdminSubjectChangeResult> AddTenantAdminSubject(TenantAdminSubjectRequest request, ServerCallContext context);

    /// <summary>
    /// Revokes a subject's tenant-admin authority over a tenant. An
    /// <b>operator-or-tenant-admin</b> action, enforced fail-closed by the facade,
    /// which refuses the removal of a tenant's last admin subject. Implemented in
    /// <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantAdminSubjectChangeResult> RemoveTenantAdminSubject(TenantAdminSubjectRequest request, ServerCallContext context);

    /// <summary>
    /// Lists a tenant's cross-tenant grants in both directions - those it issued
    /// and those offered to it. An <b>operator-or-tenant-admin</b> action on that
    /// tenant, enforced fail-closed by the facade. Implemented in
    /// <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantGrantReport> ListCrossTenantGrants(TenantAdminTenantRequest request, ServerCallContext context);

    /// <summary>
    /// Offers a cross-tenant grant, creating it pending. An
    /// <b>operator-or-admin-of-the-granting-tenant</b> action, enforced
    /// fail-closed by the facade. A pending grant authorizes nothing. Implemented
    /// in <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantGrantChangeResult> OfferCrossTenantGrant(TenantAdminGrantOfferRequest request, ServerCallContext context);

    /// <summary>
    /// Approves a pending cross-tenant grant so it begins to authorize. An
    /// <b>operator-or-admin-of-the-grantee-tenant</b> action, enforced fail-closed
    /// by the facade. Implemented in <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantGrantChangeResult> ApproveCrossTenantGrant(TenantAdminGrantRequest request, ServerCallContext context);

    /// <summary>
    /// Declines a pending cross-tenant grant. An
    /// <b>operator-or-admin-of-the-grantee-tenant</b> action, enforced fail-closed
    /// by the facade. Implemented in <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantGrantChangeResult> RejectCrossTenantGrant(TenantAdminGrantRequest request, ServerCallContext context);

    /// <summary>
    /// Withdraws an active cross-tenant grant. An
    /// <b>operator-or-admin-of-either-party</b> action, enforced fail-closed by the
    /// facade. Implemented in <see cref="LatticeTenantAdminGrpcService"/>.
    /// </summary>
    public abstract Task<TenantGrantChangeResult> RevokeCrossTenantGrant(TenantAdminGrantRequest request, ServerCallContext context);

    /// <summary>
    /// gRPC binding hook invoked by <c>Grpc.AspNetCore</c>. Called once at startup
    /// with <paramref name="serviceImpl"/> set to <see langword="null"/> to record
    /// method metadata; the actual service instance is resolved per request from
    /// DI.
    /// </summary>
    public static void BindService(ServiceBinderBase binder, LatticeTenantAdminGrpcServiceBase? serviceImpl)
    {
        ArgumentNullException.ThrowIfNull(binder);

        var methods = LatticeTenantAdminGrpcMethodsHolder.Current
            ?? throw new InvalidOperationException(
                "LatticeTenantAdminGrpcMethodsHolder.Current was not initialised before BindService. "
                + $"Ensure {nameof(LatticeTenantAdminApiGrpcServiceCollectionExtensions.AddLatticeTenantAdminApiGrpc)} ran and that "
                + $"{nameof(LatticeTenantAdminApiGrpcServiceCollectionExtensions.MapLatticeTenantAdminApiGrpc)} pre-resolved "
                + "LatticeTenantAdminGrpcMethods before Grpc.AspNetCore reflected on the service type.");

        if (serviceImpl is null)
        {
            binder.AddMethod(methods.CreateTenant, (UnaryServerMethod<TenantAdminCreateRequest, TenantCreationResult>?)null);
            binder.AddMethod(methods.SuspendTenant, (UnaryServerMethod<TenantAdminTenantRequest, TenantStatusChangeResult>?)null);
            binder.AddMethod(methods.ResumeTenant, (UnaryServerMethod<TenantAdminTenantRequest, TenantStatusChangeResult>?)null);
            binder.AddMethod(methods.DeleteTenant, (UnaryServerMethod<TenantAdminTenantRequest, TenantDeletionResult>?)null);
            binder.AddMethod(methods.SetTenantQuotas, (UnaryServerMethod<TenantAdminSetQuotasRequest, TenantQuotasUpdateResult>?)null);
            binder.AddMethod(methods.GetAuthScheme, (UnaryServerMethod<AuthSchemeAdvertisementRequest, AuthSchemeAdvertisement>?)null);
            binder.AddMethod(methods.GetCurrentTenant, (UnaryServerMethod<TenantSelfCurrentRequest, TenantDescriptor>?)null);
            binder.AddMethod(methods.ListAccessibleTenants, (UnaryServerMethod<TenantSelfListRequest, TenantSelfDescriptorList>?)null);
            binder.AddMethod(methods.GetTenant, (UnaryServerMethod<TenantAdminTenantRequest, TenantStatusReport>?)null);
            binder.AddMethod(methods.AuthorizeAllowedRegions, (UnaryServerMethod<TenantAdminRegionSetRequest, TenantRegionAuthorizationResult>?)null);
            binder.AddMethod(methods.SetTenantResidency, (UnaryServerMethod<TenantAdminRegionSetRequest, TenantResidencyChangeResult>?)null);
            binder.AddMethod(methods.GetTenantRegionStatus, (UnaryServerMethod<TenantAdminTenantRequest, TenantRegionStatusReport>?)null);
            binder.AddMethod(methods.AdvanceTenantRegion, (UnaryServerMethod<TenantAdminRegionSetRequest, TenantRegionStatusReport>?)null);
            binder.AddMethod(methods.GetTenantQuotaUsage, (UnaryServerMethod<TenantAdminTenantRequest, TenantQuotaUsageReport>?)null);
            binder.AddMethod(methods.ListTenantAdminSubjects, (UnaryServerMethod<TenantAdminTenantRequest, TenantAdminSubjectReport>?)null);
            binder.AddMethod(methods.AddTenantAdminSubject, (UnaryServerMethod<TenantAdminSubjectRequest, TenantAdminSubjectChangeResult>?)null);
            binder.AddMethod(methods.RemoveTenantAdminSubject, (UnaryServerMethod<TenantAdminSubjectRequest, TenantAdminSubjectChangeResult>?)null);
            binder.AddMethod(methods.ListCrossTenantGrants, (UnaryServerMethod<TenantAdminTenantRequest, TenantGrantReport>?)null);
            binder.AddMethod(methods.OfferCrossTenantGrant, (UnaryServerMethod<TenantAdminGrantOfferRequest, TenantGrantChangeResult>?)null);
            binder.AddMethod(methods.ApproveCrossTenantGrant, (UnaryServerMethod<TenantAdminGrantRequest, TenantGrantChangeResult>?)null);
            binder.AddMethod(methods.RejectCrossTenantGrant, (UnaryServerMethod<TenantAdminGrantRequest, TenantGrantChangeResult>?)null);
            binder.AddMethod(methods.RevokeCrossTenantGrant, (UnaryServerMethod<TenantAdminGrantRequest, TenantGrantChangeResult>?)null);
            BindTenantAccessMetadata(binder, methods);
            BindAuditMetadata(binder, methods);
            return;
        }

        binder.AddMethod(methods.CreateTenant, new UnaryServerMethod<TenantAdminCreateRequest, TenantCreationResult>(serviceImpl.CreateTenant));
        binder.AddMethod(methods.SuspendTenant, new UnaryServerMethod<TenantAdminTenantRequest, TenantStatusChangeResult>(serviceImpl.SuspendTenant));
        binder.AddMethod(methods.ResumeTenant, new UnaryServerMethod<TenantAdminTenantRequest, TenantStatusChangeResult>(serviceImpl.ResumeTenant));
        binder.AddMethod(methods.DeleteTenant, new UnaryServerMethod<TenantAdminTenantRequest, TenantDeletionResult>(serviceImpl.DeleteTenant));
        binder.AddMethod(methods.SetTenantQuotas, new UnaryServerMethod<TenantAdminSetQuotasRequest, TenantQuotasUpdateResult>(serviceImpl.SetTenantQuotas));
        binder.AddMethod(methods.GetAuthScheme, new UnaryServerMethod<AuthSchemeAdvertisementRequest, AuthSchemeAdvertisement>(serviceImpl.GetAuthScheme));
        binder.AddMethod(methods.GetCurrentTenant, new UnaryServerMethod<TenantSelfCurrentRequest, TenantDescriptor>(serviceImpl.GetCurrentTenant));
        binder.AddMethod(methods.ListAccessibleTenants, new UnaryServerMethod<TenantSelfListRequest, TenantSelfDescriptorList>(serviceImpl.ListAccessibleTenants));
        binder.AddMethod(methods.GetTenant, new UnaryServerMethod<TenantAdminTenantRequest, TenantStatusReport>(serviceImpl.GetTenant));
        binder.AddMethod(methods.AuthorizeAllowedRegions, new UnaryServerMethod<TenantAdminRegionSetRequest, TenantRegionAuthorizationResult>(serviceImpl.AuthorizeAllowedRegions));
        binder.AddMethod(methods.SetTenantResidency, new UnaryServerMethod<TenantAdminRegionSetRequest, TenantResidencyChangeResult>(serviceImpl.SetTenantResidency));
        binder.AddMethod(methods.GetTenantRegionStatus, new UnaryServerMethod<TenantAdminTenantRequest, TenantRegionStatusReport>(serviceImpl.GetTenantRegionStatus));
        binder.AddMethod(methods.AdvanceTenantRegion, new UnaryServerMethod<TenantAdminRegionSetRequest, TenantRegionStatusReport>(serviceImpl.AdvanceTenantRegion));
        binder.AddMethod(methods.GetTenantQuotaUsage, new UnaryServerMethod<TenantAdminTenantRequest, TenantQuotaUsageReport>(serviceImpl.GetTenantQuotaUsage));
        binder.AddMethod(methods.ListTenantAdminSubjects, new UnaryServerMethod<TenantAdminTenantRequest, TenantAdminSubjectReport>(serviceImpl.ListTenantAdminSubjects));
        binder.AddMethod(methods.AddTenantAdminSubject, new UnaryServerMethod<TenantAdminSubjectRequest, TenantAdminSubjectChangeResult>(serviceImpl.AddTenantAdminSubject));
        binder.AddMethod(methods.RemoveTenantAdminSubject, new UnaryServerMethod<TenantAdminSubjectRequest, TenantAdminSubjectChangeResult>(serviceImpl.RemoveTenantAdminSubject));
        binder.AddMethod(methods.ListCrossTenantGrants, new UnaryServerMethod<TenantAdminTenantRequest, TenantGrantReport>(serviceImpl.ListCrossTenantGrants));
        binder.AddMethod(methods.OfferCrossTenantGrant, new UnaryServerMethod<TenantAdminGrantOfferRequest, TenantGrantChangeResult>(serviceImpl.OfferCrossTenantGrant));
        binder.AddMethod(methods.ApproveCrossTenantGrant, new UnaryServerMethod<TenantAdminGrantRequest, TenantGrantChangeResult>(serviceImpl.ApproveCrossTenantGrant));
        binder.AddMethod(methods.RejectCrossTenantGrant, new UnaryServerMethod<TenantAdminGrantRequest, TenantGrantChangeResult>(serviceImpl.RejectCrossTenantGrant));
        binder.AddMethod(methods.RevokeCrossTenantGrant, new UnaryServerMethod<TenantAdminGrantRequest, TenantGrantChangeResult>(serviceImpl.RevokeCrossTenantGrant));
        BindTenantAccess(binder, methods, serviceImpl);
        BindAudit(binder, methods, serviceImpl);
    }
}

/// <summary>
/// Server-side gRPC service for the tenant-administration control API. Adapts each
/// RPC onto the transport-agnostic <see cref="ILatticeTenantAdmin"/> facade,
/// mapping the facade's results onto the serializable wire responses and
/// translating argument failures, precondition failures, and authorization
/// denials onto gRPC status codes.
/// </summary>
internal sealed partial class LatticeTenantAdminGrpcService : LatticeTenantAdminGrpcServiceBase
{
    private readonly ILatticeTenantAdmin _control;
    private readonly ILatticeTenantSelfService _selfService;
    private readonly ILatticeTenantRegionAdmin? _regionAdmin;
    private readonly ILatticeTenantQuotaUsage? _quotaUsage;
    private readonly ILatticeTenantAccessAdmin? _accessAdmin;
    private readonly ILatticeTenantGrantAdmin? _grantAdmin;
    private readonly ILatticeTenantDirectoryAdmin? _directoryAdmin;
    private readonly ILatticeTenantPolicyAdmin? _policyAdmin;
    private readonly ILatticeTenantAuditLog? _auditLog;
    private readonly ILatticeTenantAdminApiCredentialBridge _credentialBridge;
    private readonly ILatticeTenantAdminApiAuthSchemeSource _authSchemeSource;
    private readonly IOptions<LatticeTenantAdminApiGrpcOptions> _options;
    private readonly ILogger<LatticeTenantAdminGrpcService> _logger;

    /// <summary>
    /// Initialises the service. The <paramref name="methods"/> parameter is unused
    /// in the body but load-bearing on the constructor: resolving it forces the DI
    /// container to build the <see cref="LatticeTenantAdminGrpcMethods"/> singleton
    /// (whose factory populates
    /// <see cref="LatticeTenantAdminGrpcMethodsHolder.Current"/>) before this
    /// service resolves, so the static
    /// <see cref="LatticeTenantAdminGrpcServiceBase.BindService"/> hook always
    /// observes a populated holder.
    /// </summary>
    /// <remarks>
    /// <paramref name="regionAdmin"/>, <paramref name="quotaUsage"/>,
    /// <paramref name="accessAdmin"/>, <paramref name="grantAdmin"/>,
    /// <paramref name="directoryAdmin"/>, <paramref name="policyAdmin"/> and
    /// <paramref name="auditLog"/> are
    /// <b>optional</b>. Each is a separate
    /// opt-in registration (and the usage facade may also be absent on a host
    /// running an older facade package), so a host that binds tenant
    /// administration without any of them must keep working exactly as it did
    /// before those RPCs existed: the binding still serves every lifecycle and
    /// self-service RPC, and the RPCs of an absent facade answer
    /// <see cref="StatusCode.Unimplemented"/> rather than failing container
    /// construction at startup.
    /// </remarks>
    public LatticeTenantAdminGrpcService(
        LatticeTenantAdminGrpcMethods methods,
        ILatticeTenantAdmin control,
        ILatticeTenantSelfService selfService,
        ILatticeTenantAdminApiCredentialBridge credentialBridge,
        ILatticeTenantAdminApiAuthSchemeSource authSchemeSource,
        IOptions<LatticeTenantAdminApiGrpcOptions> options,
        ILogger<LatticeTenantAdminGrpcService> logger,
        ILatticeTenantRegionAdmin? regionAdmin = null,
        ILatticeTenantQuotaUsage? quotaUsage = null,
        ILatticeTenantAccessAdmin? accessAdmin = null,
        ILatticeTenantGrantAdmin? grantAdmin = null,
        ILatticeTenantDirectoryAdmin? directoryAdmin = null,
        ILatticeTenantPolicyAdmin? policyAdmin = null,
        ILatticeTenantAuditLog? auditLog = null)
    {
        ArgumentNullException.ThrowIfNull(methods);
        ArgumentNullException.ThrowIfNull(control);
        ArgumentNullException.ThrowIfNull(selfService);
        ArgumentNullException.ThrowIfNull(credentialBridge);
        ArgumentNullException.ThrowIfNull(authSchemeSource);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _control = control;
        _selfService = selfService;
        _regionAdmin = regionAdmin;
        _quotaUsage = quotaUsage;
        _accessAdmin = accessAdmin;
        _grantAdmin = grantAdmin;
        _directoryAdmin = directoryAdmin;
        _policyAdmin = policyAdmin;
        _auditLog = auditLog;
        _credentialBridge = credentialBridge;
        _authSchemeSource = authSchemeSource;
        _options = options;
        _logger = logger;
    }

    /// <summary>
    /// Lifts the caller's asserted active tenant onto the ambient
    /// <see cref="LatticeActiveTenantContext"/> for the duration of the call, so
    /// the self-service surface reports the tenant the caller is actually acting
    /// as, and the admin surface sees that scope rather than the reserved default.
    /// Returns <see langword="null"/> (no scope, no allocation) when no tenant is
    /// asserted, so a tenancy-off cluster is unchanged. The assertion is
    /// re-validated against the caller's own membership downstream; this seam only
    /// carries it.
    /// </summary>
    private IDisposable? StampActiveTenant(ServerCallContext context)
        => LatticeActiveTenantAssertion.Stamp(
            context,
            static (ctx, name) => ctx.RequestHeaders?.GetValue(name),
            _options.Value.ActiveTenantHeaderName);

    /// <summary>
    /// Bridges the caller identity on <paramref name="context"/> into the ambient
    /// <see cref="LatticeCredentialContext"/> for the duration of the returned
    /// scope, so the facade's own fail-closed access gate resolves the caller's
    /// subject. Returns <see langword="null"/> (no scope) when the call carries no
    /// credential, leaving the caller anonymous. This is orthogonal to, and runs
    /// after, the transport-level <see cref="ILatticeTenantAdminApiAuthorizer"/>
    /// gate.
    /// </summary>
    private IDisposable? StampCallerCredential(ServerCallContext context)
    {
        var credential = _credentialBridge.Resolve(context);
        return credential is null ? null : LatticeCredentialContext.With(credential);
    }

    /// <inheritdoc />
    public override Task<TenantCreationResult> CreateTenant(TenantAdminCreateRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.CreateTenantAsync(req.TenantId, req.AdminSubjects, ct));

    /// <inheritdoc />
    public override Task<TenantStatusChangeResult> SuspendTenant(TenantAdminTenantRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.SuspendTenantAsync(req.TenantId, ct));

    /// <inheritdoc />
    public override Task<TenantStatusChangeResult> ResumeTenant(TenantAdminTenantRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ResumeTenantAsync(req.TenantId, ct));

    /// <inheritdoc />
    public override Task<TenantDeletionResult> DeleteTenant(TenantAdminTenantRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.DeleteTenantAsync(req.TenantId, ct));

    /// <inheritdoc />
    public override Task<TenantQuotasUpdateResult> SetTenantQuotas(TenantAdminSetQuotasRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.SetTenantQuotasAsync(req.TenantId, req.Quotas, ct));

    /// <inheritdoc />
    public override Task<AuthSchemeAdvertisement> GetAuthScheme(AuthSchemeAdvertisementRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        // Unauthenticated by design (the interceptor exempts this method), so no
        // credential is bridged and only the public advertisement is returned.
        return Task.FromResult(_authSchemeSource.GetAdvertisement());
    }

    /// <inheritdoc />
    public override Task<TenantDescriptor> GetCurrentTenant(TenantSelfCurrentRequest request, ServerCallContext context)
        => InvokeSelfServiceAsync(request, context, static (service, _, ct) => service.GetCurrentTenantAsync(ct));

    /// <inheritdoc />
    public override async Task<TenantSelfDescriptorList> ListAccessibleTenants(TenantSelfListRequest request, ServerCallContext context)
    {
        var tenants = await InvokeSelfServiceAsync(
            request,
            context,
            static (service, _, ct) => service.ListAccessibleTenantsAsync(ct)).ConfigureAwait(false);
        return new TenantSelfDescriptorList { Tenants = tenants };
    }

    /// <inheritdoc />
    public override Task<TenantStatusReport> GetTenant(TenantAdminTenantRequest request, ServerCallContext context)
        => InvokeSelfServiceAsync(request, context, static (service, req, ct) => service.GetTenantAsync(req.TenantId, ct));

    /// <inheritdoc />
    public override Task<TenantRegionAuthorizationResult> AuthorizeAllowedRegions(TenantAdminRegionSetRequest request, ServerCallContext context)
        => InvokeRegionAdminAsync(request, context, static (admin, req, ct) => admin.AuthorizeAllowedRegionsAsync(req.TenantId, req.Regions, ct));

    /// <inheritdoc />
    public override Task<TenantResidencyChangeResult> SetTenantResidency(TenantAdminRegionSetRequest request, ServerCallContext context)
        => InvokeRegionAdminAsync(request, context, static (admin, req, ct) => admin.SetResidencyAsync(req.TenantId, req.Regions, req.AllowStrandingUnenrolledTrees, ct));

    /// <inheritdoc />
    public override Task<TenantRegionStatusReport> GetTenantRegionStatus(TenantAdminTenantRequest request, ServerCallContext context)
        => InvokeRegionAdminAsync(request, context, static (admin, req, ct) => admin.GetTenantRegionStatusAsync(req.TenantId, ct));

    /// <inheritdoc />
    public override Task<TenantRegionStatusReport> AdvanceTenantRegion(TenantAdminRegionSetRequest request, ServerCallContext context)
        => InvokeRegionAdminAsync(request, context, static (admin, req, ct) =>
            admin.AdvanceRegionAsync(req.TenantId, req.RegionId ?? string.Empty, req.AcknowledgeDataInPlace, ct));

    /// <inheritdoc />
    public override async Task<TenantQuotaUsageReport> GetTenantQuotaUsage(TenantAdminTenantRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        // The usage facade ships with the tenant-administration facade package, so
        // its absence means the host is running an older one. Answer honestly
        // rather than faulting container construction at startup, exactly as the
        // opt-in region-residency RPCs do.
        if (_quotaUsage is not { } quotaUsage)
        {
            throw new RpcException(new Status(
                StatusCode.Unimplemented,
                "This cluster does not serve tenant usage against quota. Register the "
                + "tenant usage facade to enable it."));
        }

        using var activeTenantScope = StampActiveTenant(context);
        using var credentialScope = StampCallerCredential(context);

        try
        {
            return await quotaUsage
                .GetQuotaUsageAsync(request.TenantId, context.CancellationToken)
                .ConfigureAwait(false);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The tenant usage request was cancelled."));
        }
        // The facade unifies an unauthorized tenant with an absent one into a
        // single not-found, so this is the only refusal a caller can observe and
        // the transport must not widen it back into a distinguishable denial.
        catch (TenantNotFoundException ex)
        {
            throw new RpcException(new Status(StatusCode.NotFound, ex.Message));
        }
        catch (LatticeAuthorizationDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (ArgumentException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        // A fail-closed tenant resolution: the caller has no valid active tenant, or
        // may not act as the one it asserted. An authorization outcome, not a server
        // fault, so it must not fall through to Internal below.
        catch (LatticeTenantAccessDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (LatticeSaturatedException saturatedEx)
        {
            // Storage back-pressure is a deliberate "busy, retry later" refusal (#5723):
            // report the retryable ResourceExhausted, not a precondition or server fault.
            throw new RpcException(new Status(StatusCode.ResourceExhausted, saturatedEx.WriteOutcomeUnknown ? "A transient storage fault failed the request, so the outcome of any write it made is unknown: it may have been applied. Retry after a short backoff." : "The store is busy (storage back-pressure) and the request was refused. Retry after a short backoff."));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Api.TenantAdmin: gRPC tenant-usage call to {Method} failed.", context.Method);
            throw new RpcException(new Status(StatusCode.Internal, "The tenant usage request failed."));
        }
    }

    /// <inheritdoc />
    public override Task<TenantAdminSubjectReport> ListTenantAdminSubjects(TenantAdminTenantRequest request, ServerCallContext context)
        => InvokeAccessAdminAsync(request, context, static (admin, req, ct) => admin.ListAdminSubjectsAsync(req.TenantId, ct));

    /// <inheritdoc />
    public override Task<TenantAdminSubjectChangeResult> AddTenantAdminSubject(TenantAdminSubjectRequest request, ServerCallContext context)
        => InvokeAccessAdminAsync(request, context, static (admin, req, ct) => admin.AddAdminSubjectAsync(req.TenantId, req.SubjectId, ct));

    /// <inheritdoc />
    public override Task<TenantAdminSubjectChangeResult> RemoveTenantAdminSubject(TenantAdminSubjectRequest request, ServerCallContext context)
        => InvokeAccessAdminAsync(request, context, static (admin, req, ct) => admin.RemoveAdminSubjectAsync(req.TenantId, req.SubjectId, ct));

    /// <inheritdoc />
    public override Task<TenantGrantReport> ListCrossTenantGrants(TenantAdminTenantRequest request, ServerCallContext context)
        => InvokeGrantAdminAsync(request, context, static (admin, req, ct) => admin.ListGrantsAsync(req.TenantId, ct));

    /// <inheritdoc />
    public override Task<TenantGrantChangeResult> OfferCrossTenantGrant(TenantAdminGrantOfferRequest request, ServerCallContext context)
        => InvokeGrantAdminAsync(request, context, static (admin, req, ct) =>
            admin.OfferGrantAsync(req.GranterTenantId, req.GranteeTenantId, req.Scope, req.Operations, ct));

    /// <inheritdoc />
    public override Task<TenantGrantChangeResult> ApproveCrossTenantGrant(TenantAdminGrantRequest request, ServerCallContext context)
        => InvokeGrantAdminAsync(request, context, static (admin, req, ct) =>
            admin.ApproveGrantAsync(req.GranterTenantId, req.GranteeTenantId, req.Scope, ct));

    /// <inheritdoc />
    public override Task<TenantGrantChangeResult> RejectCrossTenantGrant(TenantAdminGrantRequest request, ServerCallContext context)
        => InvokeGrantAdminAsync(request, context, static (admin, req, ct) =>
            admin.RejectGrantAsync(req.GranterTenantId, req.GranteeTenantId, req.Scope, ct));

    /// <inheritdoc />
    public override Task<TenantGrantChangeResult> RevokeCrossTenantGrant(TenantAdminGrantRequest request, ServerCallContext context)
        => InvokeGrantAdminAsync(request, context, static (admin, req, ct) =>
            admin.RevokeGrantAsync(req.GranterTenantId, req.GranteeTenantId, req.Scope, ct));

    /// <summary>
    /// Runs a cross-tenant grant call under the caller-credential and
    /// asserted-tenant scopes, mapping the facade's outcomes onto gRPC status
    /// codes. Authorization stays entirely at the facade's own tenant-tier,
    /// fail-closed gate - platform operator <b>or</b> a live admin subject of the
    /// side the operation belongs to, which differs per operation (granting tenant
    /// to offer, grantee to approve or reject, either to revoke) - and is
    /// independent of the data-plane default effect; the transport interceptor
    /// only applies the coarse per-operation host policy on top.
    /// </summary>
    /// <remarks>
    /// <see cref="TenantGrantNotFoundException"/> and
    /// <see cref="TenantGrantTransitionException"/> both derive directly from
    /// <see cref="Exception"/>, so without explicit arms they would fall to the
    /// catch-all and reach the caller as an opaque <c>Internal</c>. An unoffered
    /// grant is a <c>NotFound</c>, and the facade deliberately reports an
    /// unregistered granting tenant the same way so tenant existence cannot be
    /// probed. An illegal transition is a precondition breach on a well-formed
    /// request, so it maps to <c>FailedPrecondition</c>, matching the sibling
    /// <see cref="TenantLastAdminSubjectException"/> and
    /// <see cref="TenantLastRegionException"/> guards.
    /// </remarks>
    private async Task<TResponse> InvokeGrantAdminAsync<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeTenantGrantAdmin, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        // The cross-tenant grant facade is a separate opt-in. A host that binds
        // tenant administration without it serves every other RPC unchanged and
        // answers these five honestly rather than faulting at startup.
        if (_grantAdmin is not { } grantAdmin)
        {
            throw new RpcException(new Status(
                StatusCode.Unimplemented,
                "This cluster does not serve cross-tenant grant administration. Register the "
                + "cross-tenant grant facade to enable it."));
        }

        using var activeTenantScope = StampActiveTenant(context);
        using var credentialScope = StampCallerCredential(context);

        try
        {
            return await handler(grantAdmin, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The cross-tenant grant request was cancelled."));
        }
        catch (LatticeAuthorizationDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (TenantNotFoundException ex)
        {
            throw new RpcException(new Status(StatusCode.NotFound, ex.Message));
        }
        catch (TenantGrantNotFoundException ex)
        {
            throw new RpcException(new Status(StatusCode.NotFound, ex.Message));
        }
        catch (TenantGrantTransitionException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (ReservedTenantOperationException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (LatticeSaturatedException saturatedEx)
        {
            // Storage back-pressure is a deliberate "busy, retry later" refusal (#5723):
            // report the retryable ResourceExhausted, not a precondition or server fault.
            throw new RpcException(new Status(StatusCode.ResourceExhausted, saturatedEx.WriteOutcomeUnknown ? "A transient storage fault failed the request, so the outcome of any write it made is unknown: it may have been applied. Retry after a short backoff." : "The store is busy (storage back-pressure) and the request was refused. Retry after a short backoff."));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (InvalidOperationException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (ArgumentException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        // A fail-closed tenant resolution: the caller has no valid active tenant, or
        // may not act as the one it asserted. An authorization outcome, not a server
        // fault, so it must not fall through to Internal below.
        catch (LatticeTenantAccessDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Api.TenantAdmin: gRPC cross-tenant grant call to {Method} failed.", context.Method);
            throw new RpcException(new Status(StatusCode.Internal, "The cross-tenant grant request failed."));
        }
    }

    /// <summary>
    /// Runs a tenant access-administration (admin-subject) call under the
    /// caller-credential and asserted-tenant scopes, mapping the facade's outcomes
    /// onto gRPC status codes. Authorization stays entirely at the facade's own
    /// tenant-tier, fail-closed gate - platform operator <b>or</b> a live admin
    /// subject of the target tenant - which is independent of the data-plane
    /// default effect; the transport interceptor only applies the coarse
    /// per-operation host policy on top.
    /// </summary>
    /// <remarks>
    /// <see cref="TenantLastAdminSubjectException"/> derives directly from
    /// <see cref="Exception"/>, so without an explicit arm it would fall to the
    /// catch-all and reach the caller as an opaque <c>Internal</c>. It is a
    /// precondition breach on a well-formed request - the caller must add a
    /// replacement before removing the last admin subject - so it maps to
    /// <c>FailedPrecondition</c>, matching the sibling
    /// <see cref="TenantLastRegionException"/> residency guard.
    /// </remarks>
    private async Task<TResponse> InvokeAccessAdminAsync<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeTenantAccessAdmin, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        // The access-administration facade is a separate opt-in. A host that binds
        // tenant administration without it serves every other RPC unchanged and
        // answers these three honestly rather than faulting at startup.
        if (_accessAdmin is not { } accessAdmin)
        {
            throw new RpcException(new Status(
                StatusCode.Unimplemented,
                "This cluster does not serve tenant access administration. Register the "
                + "tenant access-administration facade to enable it."));
        }

        using var activeTenantScope = StampActiveTenant(context);
        using var credentialScope = StampCallerCredential(context);

        try
        {
            return await handler(accessAdmin, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The tenant access-administration request was cancelled."));
        }
        catch (LatticeAuthorizationDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (TenantNotFoundException ex)
        {
            throw new RpcException(new Status(StatusCode.NotFound, ex.Message));
        }
        // The unbypassable last-admin-subject guard: a well-formed request the
        // cluster state refuses, so a precondition breach rather than a bad argument.
        catch (TenantLastAdminSubjectException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (ReservedTenantOperationException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (LatticeSaturatedException saturatedEx)
        {
            // Storage back-pressure is a deliberate "busy, retry later" refusal (#5723):
            // report the retryable ResourceExhausted, not a precondition or server fault.
            throw new RpcException(new Status(StatusCode.ResourceExhausted, saturatedEx.WriteOutcomeUnknown ? "A transient storage fault failed the request, so the outcome of any write it made is unknown: it may have been applied. Retry after a short backoff." : "The store is busy (storage back-pressure) and the request was refused. Retry after a short backoff."));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (InvalidOperationException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (ArgumentException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        // A fail-closed tenant resolution: the caller has no valid active tenant, or
        // may not act as the one it asserted. An authorization outcome, not a server
        // fault, so it must not fall through to Internal below.
        catch (LatticeTenantAccessDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Api.TenantAdmin: gRPC access-administration call to {Method} failed.", context.Method);
            throw new RpcException(new Status(StatusCode.Internal, "The tenant access-administration request failed."));
        }
    }

    /// <summary>
    /// Runs a per-tenant region-residency call under the caller-credential and
    /// asserted-tenant scopes, mapping the facade's outcomes onto gRPC status
    /// codes. Authorization stays entirely at the facade's own two-tier,
    /// fail-closed gate - operator-only for the allowed set, operator-or-tenant-admin
    /// for residency and status - which is independent of the data-plane default
    /// effect; the transport interceptor only applies the coarse per-operation host
    /// policy on top.
    /// </summary>
    /// <remarks>
    /// Every domain refusal this surface can raise has its own typed arm below and
    /// a deliberate status. In particular
    /// <see cref="TenantRegionNotAllowedException"/>,
    /// <see cref="TenantLastRegionException"/> and
    /// <see cref="TenantDrainStrandsTreesException"/> derive directly from
    /// <see cref="Exception"/>, so without an explicit arm they would fall to the
    /// catch-all and reach the caller as an opaque <c>Internal</c> - the exact
    /// defect the tenant lifecycle surface already had to fix. Both are
    /// precondition breaches on a well-formed request, so both map to
    /// <c>FailedPrecondition</c>, which is also what their own contract documents.
    /// </remarks>
    private async Task<TResponse> InvokeRegionAdminAsync<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeTenantRegionAdmin, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        // The region-residency facade is a separate opt-in. A host that binds
        // tenant administration without it serves every other RPC unchanged and
        // answers these three honestly rather than faulting at startup.
        if (_regionAdmin is not { } regionAdmin)
        {
            throw new RpcException(new Status(
                StatusCode.Unimplemented,
                "This cluster does not serve tenant region residency. Register the "
                + "region-residency facade to enable it."));
        }

        using var activeTenantScope = StampActiveTenant(context);
        using var credentialScope = StampCallerCredential(context);

        try
        {
            return await handler(regionAdmin, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The tenant region-residency request was cancelled."));
        }
        catch (LatticeAuthorizationDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (TenantNotFoundException ex)
        {
            throw new RpcException(new Status(StatusCode.NotFound, ex.Message));
        }
        // A region outside the tenant's allowed set, or a revoke of a region the
        // tenant is still resident in. The request is well-formed; the cluster
        // state refuses it, so it is a precondition breach, not a bad argument.
        catch (TenantRegionNotAllowedException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        // The unbypassable last-resident-region guard. Also a precondition breach:
        // the caller must add a region before it can remove this one.
        catch (TenantLastRegionException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        // The stranded-tree drain guard (#6411): the drain would leave a tree that is
        // not enrolled for replication with no resident region. The message names only
        // the drained tenant's own trees, to a caller already authorized to drain it.
        catch (TenantDrainStrandsTreesException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (ReservedTenantOperationException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (LatticeSaturatedException saturatedEx)
        {
            // Storage back-pressure is a deliberate "busy, retry later" refusal (#5723):
            // report the retryable ResourceExhausted, not a precondition or server fault.
            throw new RpcException(new Status(StatusCode.ResourceExhausted, saturatedEx.WriteOutcomeUnknown ? "A transient storage fault failed the request, so the outcome of any write it made is unknown: it may have been applied. Retry after a short backoff." : "The store is busy (storage back-pressure) and the request was refused. Retry after a short backoff."));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (InvalidOperationException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (ArgumentException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        // A fail-closed tenant resolution: the caller has no valid active tenant, or
        // may not act as the one it asserted. An authorization outcome, not a server
        // fault, so it must not fall through to Internal below.
        catch (LatticeTenantAccessDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Api.TenantAdmin: gRPC region-residency call to {Method} failed.", context.Method);
            throw new RpcException(new Status(StatusCode.Internal, "The tenant region-residency request failed."));
        }
    }

    private async Task<TResponse> InvokeAsync<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeTenantAdmin, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        using var activeTenantScope = StampActiveTenant(context);
        using var credentialScope = StampCallerCredential(context);

        try
        {
            return await handler(_control, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The tenant-administration control-API request was cancelled."));
        }
        catch (LatticeAuthorizationDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (TenantAlreadyExistsException ex)
        {
            // A create against an already-registered tenant: a distinct
            // precondition breach, surfaced as AlreadyExists so a client can tell
            // it apart from a bad argument.
            throw new RpcException(new Status(StatusCode.AlreadyExists, ex.Message));
        }
        catch (TenantNotFoundException ex)
        {
            throw new RpcException(new Status(StatusCode.NotFound, ex.Message));
        }
        catch (ReservedTenantOperationException ex)
        {
            // An operation was attempted against the reserved default tenant that
            // can never be its target (for example delete or suspend). It is a
            // precondition failure, not a bad argument.
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (LatticeSaturatedException saturatedEx)
        {
            // Storage back-pressure is a deliberate "busy, retry later" refusal (#5723):
            // report the retryable ResourceExhausted, not a precondition or server fault.
            throw new RpcException(new Status(StatusCode.ResourceExhausted, saturatedEx.WriteOutcomeUnknown ? "A transient storage fault failed the request, so the outcome of any write it made is unknown: it may have been applied. Retry after a short backoff." : "The store is busy (storage back-pressure) and the request was refused. Retry after a short backoff."));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (InvalidOperationException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (ArgumentException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        // A fail-closed tenant resolution: the caller has no valid active tenant,
        // or may not act as the one it asserted. That is an authorization outcome,
        // not a server fault, so it must not fall through to Internal below - which
        // would replace the actionable reason with a generic message and invite a
        // client to retry a decision that will never change.
        catch (LatticeTenantAccessDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Api.TenantAdmin: gRPC call to {Method} failed.", context.Method);
            throw new RpcException(new Status(StatusCode.Internal, "The tenant-administration control-API request failed."));
        }
    }

    /// <summary>
    /// Runs a read-only self-service call under the caller-credential scope, mapping
    /// the facade's fail-closed outcomes onto gRPC status codes. The self-service
    /// facade never mutates and unifies "no such tenant" with "not authorized to see
    /// it" into a single <see cref="TenantNotFoundException"/> (NotFound), so a
    /// caller can never probe for a tenant outside its authority; an invalid tenant
    /// id surfaces as InvalidArgument. The credential is stamped exactly as for the
    /// admin path, but the interceptor exempts these methods from the admin
    /// authorizer, so scoping is enforced solely at the facade - the single narrowest
    /// seam.
    /// </summary>
    private async Task<TResponse> InvokeSelfServiceAsync<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeTenantSelfService, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        using var activeTenantScope = StampActiveTenant(context);
        using var credentialScope = StampCallerCredential(context);

        try
        {
            return await handler(_selfService, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The tenant self-service request was cancelled."));
        }
        catch (LatticeAuthorizationDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (TenantNotFoundException ex)
        {
            throw new RpcException(new Status(StatusCode.NotFound, ex.Message));
        }
        catch (ArgumentException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        // A fail-closed tenant resolution: the caller has no valid active tenant,
        // or may not act as the one it asserted. That is an authorization outcome,
        // not a server fault, so it must not fall through to Internal below - which
        // would replace the actionable reason with a generic message and invite a
        // client to retry a decision that will never change.
        catch (LatticeTenantAccessDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (LatticeSaturatedException saturatedEx)
        {
            // Storage back-pressure is a deliberate "busy, retry later" refusal (#5723):
            // report the retryable ResourceExhausted, not a precondition or server fault.
            throw new RpcException(new Status(StatusCode.ResourceExhausted, saturatedEx.WriteOutcomeUnknown ? "A transient storage fault failed the request, so the outcome of any write it made is unknown: it may have been applied. Retry after a short backoff." : "The store is busy (storage back-pressure) and the request was refused. Retry after a short backoff."));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.TenantAdmin: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Api.TenantAdmin: gRPC self-service call to {Method} failed.", context.Method);
            throw new RpcException(new Status(StatusCode.Internal, "The tenant self-service request failed."));
        }
    }
}
