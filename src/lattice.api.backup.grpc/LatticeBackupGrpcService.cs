using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Api.Backup;
using Orleans.Lattice.Api.Operations;
using Orleans.Lattice.Backup;
using Orleans.Runtime;

namespace Orleans.Lattice.Api.Backup.Grpc;

/// <summary>
/// Abstract base for the backup control-API gRPC service. Carries the
/// <see cref="BindServiceMethodAttribute"/> that <c>Grpc.AspNetCore</c> reflects
/// against to discover and register the unary RPCs (<c>ListBackups</c>, <c>DescribeBackup</c>,
/// <c>DeleteBackup</c>, <c>RevertRestore</c>,
/// <c>GetAuthScheme</c>) and the server-streaming RPCs (<c>StreamBackups</c>,
/// <c>ExportArtifact</c>).
/// </summary>
/// <remarks>
/// The base/derived split mirrors the codegen shape <c>Grpc.Tools</c> produces
/// for a <c>.proto</c> service: the base type bears the binding metadata the
/// binder discovers, and the derived type is the concrete implementation
/// resolved from DI per request. <c>Grpc.AspNetCore</c> calls
/// <see cref="LatticeBackupGrpcServiceBase.BindService"/> once at startup with a
/// <see langword="null"/> instance to record method metadata, then resolves the
/// actual instance per request.
/// </remarks>
[BindServiceMethod(typeof(LatticeBackupGrpcServiceBase), nameof(BindService))]
internal abstract class LatticeBackupGrpcServiceBase
{
    /// <summary>Lists a cursor-resumable page of the catalog. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupCatalogPage> ListBackups(BackupCatalogRequest request, ServerCallContext context);

    /// <summary>Streams every catalogued backup, in id order. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task StreamBackups(
        BackupStreamRequest request,
        IServerStreamWriter<BackupManifest> responseStream,
        ServerCallContext context);

    /// <summary>Describes a backup and its restore chain. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupChainResponse> DescribeBackup(BackupDescribeRequest request, ServerCallContext context);

    /// <summary>Deletes a backup. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupDeleteResponse> DeleteBackup(BackupDeleteRequest request, ServerCallContext context);

    /// <summary>Reverts a shadow-cutover restore. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<RevertRestoreResponse> RevertRestore(RestoreResponse request, ServerCallContext context);

    /// <summary>Streams one artifact's bytes chunk-wise. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task ExportArtifact(
        ArtifactExportRequest request,
        IServerStreamWriter<ArtifactChunk> responseStream,
        ServerCallContext context);

    /// <summary>
    /// Returns the endpoint's advertised auth schemes. Unauthenticated: this RPC
    /// is exempt from the authorization interceptor so a client can learn how to
    /// sign in before it holds any credential. Implemented in
    /// <see cref="LatticeBackupGrpcService"/>.
    /// </summary>
    public abstract Task<AuthSchemeAdvertisement> GetAuthScheme(AuthSchemeAdvertisementRequest request, ServerCallContext context);

    /// <summary>Probes the caller's backup / restore capabilities for a scope. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupScopeCapabilities> ProbeCapabilities(BackupCapabilityProbeRequest request, ServerCallContext context);

    /// <summary>Registers a recurring backup schedule. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupScheduleResponse> ScheduleBackup(BackupScheduleRequestMessage request, ServerCallContext context);

    /// <summary>Removes a recurring backup schedule. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupCancelScheduleResponse> CancelSchedule(BackupCancelScheduleRequestMessage request, ServerCallContext context);

    /// <summary>Reads a scope's backup schedule status. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupScopeStatusResponse> GetScopeStatus(BackupScopeStatusRequestMessage request, ServerCallContext context);

    /// <summary>Reports whether backup-health monitoring is available. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupHealthAvailabilityResponse> IsHealthMonitoringAvailable(BackupHealthAvailabilityRequest request, ServerCallContext context);

    /// <summary>Reads a backup's latest stored health report. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupHealthReportResponse> GetBackupHealth(BackupHealthGetRequestMessage request, ServerCallContext context);

    /// <summary>Configures a backup's per-backup health monitor. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupHealthConfigureResponse> ConfigureBackupHealth(BackupHealthConfigureRequestMessage request, ServerCallContext context);

    /// <summary>Reads a backup's effective health-monitor configuration. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupHealthConfigResponse> GetBackupHealthConfig(BackupHealthConfigGetRequestMessage request, ServerCallContext context);

    /// <summary>Starts a tracked full capture. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<LatticeOperationHandle> StartBackup(BackupCaptureRequestMessage request, ServerCallContext context);

    /// <summary>Starts a tracked incremental capture. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<LatticeOperationHandle> StartIncrementalBackup(BackupIncrementalCaptureRequestMessage request, ServerCallContext context);

    /// <summary>Starts a tracked backup-set capture. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<LatticeOperationHandle> StartBackupSet(BackupSetCaptureRequestMessage request, ServerCallContext context);

    /// <summary>Starts a tracked restore. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<LatticeOperationHandle> StartRestore(RestoreRequestMessage request, ServerCallContext context);

    /// <summary>Starts a tracked cold restore. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<LatticeOperationHandle> StartColdRestore(RestoreRequestMessage request, ServerCallContext context);

    /// <summary>Reads a tracked backup operation's status. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupOperationStatusResponse> GetBackupOperationStatus(BackupOperationRequestMessage request, ServerCallContext context);

    /// <summary>Lists a page of tracked backup operations. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<LatticeOperationPage> ListBackupOperations(LatticeOperationListRequest request, ServerCallContext context);

    /// <summary>Requests cancellation of a tracked backup operation. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupOperationStatusResponse> CancelBackupOperation(BackupOperationRequestMessage request, ServerCallContext context);

    /// <summary>Starts a tracked backup health check. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<LatticeOperationHandle> StartBackupHealthCheck(BackupHealthCheckRequestMessage request, ServerCallContext context);

    /// <summary>Starts a tracked catalog rebuild. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<LatticeOperationHandle> StartCatalogRebuild(BackupCatalogRebuildRequestMessage request, ServerCallContext context);

    /// <summary>Starts a tracked catalog scrub. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<LatticeOperationHandle> StartCatalogScrub(BackupCatalogScrubRequestMessage request, ServerCallContext context);

    /// <summary>Registers or updates a backup-set schedule. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupSetScheduleStatusResponse> ScheduleBackupSet(BackupSetScheduleRequestMessage request, ServerCallContext context);

    /// <summary>Pauses a backup-set schedule. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupSetScheduleActionResponse> CancelBackupSetSchedule(BackupSetScheduleNameRequestMessage request, ServerCallContext context);

    /// <summary>Removes a backup-set schedule. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupSetScheduleActionResponse> RemoveBackupSetSchedule(BackupSetScheduleRemoveRequestMessage request, ServerCallContext context);

    /// <summary>Reads a backup-set schedule's status. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupSetScheduleStatusResponse> GetBackupSetScheduleStatus(BackupSetScheduleNameRequestMessage request, ServerCallContext context);

    /// <summary>Lists the caller's backup-set schedules. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupSetScheduleListResponse> ListBackupSetSchedules(BackupSetScheduleListRequestMessage request, ServerCallContext context);

    /// <summary>Starts one run of a backup-set schedule now. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupSetScheduleActionResponse> RunBackupSetScheduleNow(BackupSetScheduleNameRequestMessage request, ServerCallContext context);

    /// <summary>Reads the live progress of a backup-set schedule's in-flight run. Implemented in <see cref="LatticeBackupGrpcService"/>.</summary>
    public abstract Task<BackupSetScheduleProgressResponse> GetBackupSetScheduleProgress(BackupSetScheduleNameRequestMessage request, ServerCallContext context);

    /// <summary>
    /// gRPC binding hook invoked by <c>Grpc.AspNetCore</c>. Called once at
    /// startup with <paramref name="serviceImpl"/> set to
    /// <see langword="null"/> to record method metadata; the actual service
    /// instance is resolved per request from DI.
    /// </summary>
    public static void BindService(ServiceBinderBase binder, LatticeBackupGrpcServiceBase? serviceImpl)
    {
        ArgumentNullException.ThrowIfNull(binder);

        var methods = LatticeBackupGrpcMethodsHolder.Current
            ?? throw new InvalidOperationException(
                "LatticeBackupGrpcMethodsHolder.Current was not initialised before BindService. "
                + $"Ensure {nameof(LatticeBackupApiGrpcServiceCollectionExtensions.AddLatticeBackupApiGrpc)} ran and that "
                + $"{nameof(LatticeBackupApiGrpcServiceCollectionExtensions.MapLatticeBackupApiGrpc)} pre-resolved "
                + "LatticeBackupGrpcMethods before Grpc.AspNetCore reflected on the service type.");

        if (serviceImpl is null)
        {
            binder.AddMethod(methods.ListBackups, (UnaryServerMethod<BackupCatalogRequest, BackupCatalogPage>?)null);
            binder.AddMethod(methods.StreamBackups, (ServerStreamingServerMethod<BackupStreamRequest, BackupManifest>?)null);
            binder.AddMethod(methods.DescribeBackup, (UnaryServerMethod<BackupDescribeRequest, BackupChainResponse>?)null);
            binder.AddMethod(methods.DeleteBackup, (UnaryServerMethod<BackupDeleteRequest, BackupDeleteResponse>?)null);
            binder.AddMethod(methods.RevertRestore, (UnaryServerMethod<RestoreResponse, RevertRestoreResponse>?)null);
            binder.AddMethod(methods.ExportArtifact, (ServerStreamingServerMethod<ArtifactExportRequest, ArtifactChunk>?)null);
            binder.AddMethod(methods.GetAuthScheme, (UnaryServerMethod<AuthSchemeAdvertisementRequest, AuthSchemeAdvertisement>?)null);
            binder.AddMethod(methods.ProbeCapabilities, (UnaryServerMethod<BackupCapabilityProbeRequest, BackupScopeCapabilities>?)null);
            binder.AddMethod(methods.ScheduleBackup, (UnaryServerMethod<BackupScheduleRequestMessage, BackupScheduleResponse>?)null);
            binder.AddMethod(methods.CancelSchedule, (UnaryServerMethod<BackupCancelScheduleRequestMessage, BackupCancelScheduleResponse>?)null);
            binder.AddMethod(methods.GetScopeStatus, (UnaryServerMethod<BackupScopeStatusRequestMessage, BackupScopeStatusResponse>?)null);
            binder.AddMethod(methods.IsHealthMonitoringAvailable, (UnaryServerMethod<BackupHealthAvailabilityRequest, BackupHealthAvailabilityResponse>?)null);
            binder.AddMethod(methods.GetBackupHealth, (UnaryServerMethod<BackupHealthGetRequestMessage, BackupHealthReportResponse>?)null);
            binder.AddMethod(methods.ConfigureBackupHealth, (UnaryServerMethod<BackupHealthConfigureRequestMessage, BackupHealthConfigureResponse>?)null);
            binder.AddMethod(methods.GetBackupHealthConfig, (UnaryServerMethod<BackupHealthConfigGetRequestMessage, BackupHealthConfigResponse>?)null);
            binder.AddMethod(methods.StartBackup, (UnaryServerMethod<BackupCaptureRequestMessage, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartIncrementalBackup, (UnaryServerMethod<BackupIncrementalCaptureRequestMessage, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartBackupSet, (UnaryServerMethod<BackupSetCaptureRequestMessage, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartRestore, (UnaryServerMethod<RestoreRequestMessage, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartColdRestore, (UnaryServerMethod<RestoreRequestMessage, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.GetBackupOperationStatus, (UnaryServerMethod<BackupOperationRequestMessage, BackupOperationStatusResponse>?)null);
            binder.AddMethod(methods.ListBackupOperations, (UnaryServerMethod<LatticeOperationListRequest, LatticeOperationPage>?)null);
            binder.AddMethod(methods.CancelBackupOperation, (UnaryServerMethod<BackupOperationRequestMessage, BackupOperationStatusResponse>?)null);
            binder.AddMethod(methods.StartBackupHealthCheck, (UnaryServerMethod<BackupHealthCheckRequestMessage, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartCatalogRebuild, (UnaryServerMethod<BackupCatalogRebuildRequestMessage, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.StartCatalogScrub, (UnaryServerMethod<BackupCatalogScrubRequestMessage, LatticeOperationHandle>?)null);
            binder.AddMethod(methods.ScheduleBackupSet, (UnaryServerMethod<BackupSetScheduleRequestMessage, BackupSetScheduleStatusResponse>?)null);
            binder.AddMethod(methods.CancelBackupSetSchedule, (UnaryServerMethod<BackupSetScheduleNameRequestMessage, BackupSetScheduleActionResponse>?)null);
            binder.AddMethod(methods.RemoveBackupSetSchedule, (UnaryServerMethod<BackupSetScheduleRemoveRequestMessage, BackupSetScheduleActionResponse>?)null);
            binder.AddMethod(methods.GetBackupSetScheduleStatus, (UnaryServerMethod<BackupSetScheduleNameRequestMessage, BackupSetScheduleStatusResponse>?)null);
            binder.AddMethod(methods.ListBackupSetSchedules, (UnaryServerMethod<BackupSetScheduleListRequestMessage, BackupSetScheduleListResponse>?)null);
            binder.AddMethod(methods.RunBackupSetScheduleNow, (UnaryServerMethod<BackupSetScheduleNameRequestMessage, BackupSetScheduleActionResponse>?)null);
            binder.AddMethod(methods.GetBackupSetScheduleProgress, (UnaryServerMethod<BackupSetScheduleNameRequestMessage, BackupSetScheduleProgressResponse>?)null);
            return;
        }

        binder.AddMethod(methods.ListBackups, new UnaryServerMethod<BackupCatalogRequest, BackupCatalogPage>(serviceImpl.ListBackups));
        binder.AddMethod(methods.StreamBackups, new ServerStreamingServerMethod<BackupStreamRequest, BackupManifest>(serviceImpl.StreamBackups));
        binder.AddMethod(methods.DescribeBackup, new UnaryServerMethod<BackupDescribeRequest, BackupChainResponse>(serviceImpl.DescribeBackup));
        binder.AddMethod(methods.DeleteBackup, new UnaryServerMethod<BackupDeleteRequest, BackupDeleteResponse>(serviceImpl.DeleteBackup));
        binder.AddMethod(methods.RevertRestore, new UnaryServerMethod<RestoreResponse, RevertRestoreResponse>(serviceImpl.RevertRestore));
        binder.AddMethod(methods.ExportArtifact, new ServerStreamingServerMethod<ArtifactExportRequest, ArtifactChunk>(serviceImpl.ExportArtifact));
        binder.AddMethod(methods.GetAuthScheme, new UnaryServerMethod<AuthSchemeAdvertisementRequest, AuthSchemeAdvertisement>(serviceImpl.GetAuthScheme));
        binder.AddMethod(methods.ProbeCapabilities, new UnaryServerMethod<BackupCapabilityProbeRequest, BackupScopeCapabilities>(serviceImpl.ProbeCapabilities));
        binder.AddMethod(methods.ScheduleBackup, new UnaryServerMethod<BackupScheduleRequestMessage, BackupScheduleResponse>(serviceImpl.ScheduleBackup));
        binder.AddMethod(methods.CancelSchedule, new UnaryServerMethod<BackupCancelScheduleRequestMessage, BackupCancelScheduleResponse>(serviceImpl.CancelSchedule));
        binder.AddMethod(methods.GetScopeStatus, new UnaryServerMethod<BackupScopeStatusRequestMessage, BackupScopeStatusResponse>(serviceImpl.GetScopeStatus));
        binder.AddMethod(methods.IsHealthMonitoringAvailable, new UnaryServerMethod<BackupHealthAvailabilityRequest, BackupHealthAvailabilityResponse>(serviceImpl.IsHealthMonitoringAvailable));
        binder.AddMethod(methods.GetBackupHealth, new UnaryServerMethod<BackupHealthGetRequestMessage, BackupHealthReportResponse>(serviceImpl.GetBackupHealth));
        binder.AddMethod(methods.ConfigureBackupHealth, new UnaryServerMethod<BackupHealthConfigureRequestMessage, BackupHealthConfigureResponse>(serviceImpl.ConfigureBackupHealth));
        binder.AddMethod(methods.GetBackupHealthConfig, new UnaryServerMethod<BackupHealthConfigGetRequestMessage, BackupHealthConfigResponse>(serviceImpl.GetBackupHealthConfig));
        binder.AddMethod(methods.StartBackup, new UnaryServerMethod<BackupCaptureRequestMessage, LatticeOperationHandle>(serviceImpl.StartBackup));
        binder.AddMethod(methods.StartIncrementalBackup, new UnaryServerMethod<BackupIncrementalCaptureRequestMessage, LatticeOperationHandle>(serviceImpl.StartIncrementalBackup));
        binder.AddMethod(methods.StartBackupSet, new UnaryServerMethod<BackupSetCaptureRequestMessage, LatticeOperationHandle>(serviceImpl.StartBackupSet));
        binder.AddMethod(methods.StartRestore, new UnaryServerMethod<RestoreRequestMessage, LatticeOperationHandle>(serviceImpl.StartRestore));
        binder.AddMethod(methods.StartColdRestore, new UnaryServerMethod<RestoreRequestMessage, LatticeOperationHandle>(serviceImpl.StartColdRestore));
        binder.AddMethod(methods.GetBackupOperationStatus, new UnaryServerMethod<BackupOperationRequestMessage, BackupOperationStatusResponse>(serviceImpl.GetBackupOperationStatus));
        binder.AddMethod(methods.ListBackupOperations, new UnaryServerMethod<LatticeOperationListRequest, LatticeOperationPage>(serviceImpl.ListBackupOperations));
        binder.AddMethod(methods.CancelBackupOperation, new UnaryServerMethod<BackupOperationRequestMessage, BackupOperationStatusResponse>(serviceImpl.CancelBackupOperation));
        binder.AddMethod(methods.StartBackupHealthCheck, new UnaryServerMethod<BackupHealthCheckRequestMessage, LatticeOperationHandle>(serviceImpl.StartBackupHealthCheck));
        binder.AddMethod(methods.StartCatalogRebuild, new UnaryServerMethod<BackupCatalogRebuildRequestMessage, LatticeOperationHandle>(serviceImpl.StartCatalogRebuild));
        binder.AddMethod(methods.StartCatalogScrub, new UnaryServerMethod<BackupCatalogScrubRequestMessage, LatticeOperationHandle>(serviceImpl.StartCatalogScrub));
        binder.AddMethod(methods.ScheduleBackupSet, new UnaryServerMethod<BackupSetScheduleRequestMessage, BackupSetScheduleStatusResponse>(serviceImpl.ScheduleBackupSet));
        binder.AddMethod(methods.CancelBackupSetSchedule, new UnaryServerMethod<BackupSetScheduleNameRequestMessage, BackupSetScheduleActionResponse>(serviceImpl.CancelBackupSetSchedule));
        binder.AddMethod(methods.RemoveBackupSetSchedule, new UnaryServerMethod<BackupSetScheduleRemoveRequestMessage, BackupSetScheduleActionResponse>(serviceImpl.RemoveBackupSetSchedule));
        binder.AddMethod(methods.GetBackupSetScheduleStatus, new UnaryServerMethod<BackupSetScheduleNameRequestMessage, BackupSetScheduleStatusResponse>(serviceImpl.GetBackupSetScheduleStatus));
        binder.AddMethod(methods.ListBackupSetSchedules, new UnaryServerMethod<BackupSetScheduleListRequestMessage, BackupSetScheduleListResponse>(serviceImpl.ListBackupSetSchedules));
        binder.AddMethod(methods.RunBackupSetScheduleNow, new UnaryServerMethod<BackupSetScheduleNameRequestMessage, BackupSetScheduleActionResponse>(serviceImpl.RunBackupSetScheduleNow));
        binder.AddMethod(methods.GetBackupSetScheduleProgress, new UnaryServerMethod<BackupSetScheduleNameRequestMessage, BackupSetScheduleProgressResponse>(serviceImpl.GetBackupSetScheduleProgress));
    }
}

/// <summary>
/// Server-side gRPC service for the backup control API. Adapts each RPC onto the
/// transport-agnostic <see cref="ILatticeBackupControl"/> facade, mapping the
/// facade's plain result records onto the serializable wire responses and
/// translating typed not-founds, argument failures, and authorization denials
/// onto gRPC status codes. Streaming RPCs drain the facade's
/// <see cref="IAsyncEnumerable{T}"/> straight to the response stream with bounded
/// memory.
/// </summary>
internal sealed class LatticeBackupGrpcService : LatticeBackupGrpcServiceBase
{
    private const string SaturatedDetail =
        "The backup store is busy (storage back-pressure) and the request was refused. Retry after a short backoff.";

    /// <summary>
    /// The detail for a <see cref="LatticeSaturatedException"/> raised by a transient
    /// storage fault (issue #6863), whose write may have been applied.
    /// </summary>
    private const string StorageFaultDetail =
        "A transient storage fault failed the request, so the outcome of any write it made is unknown: it may have been applied. Retry after a short backoff.";

    private readonly ILatticeBackupControl _control;
    private readonly ILatticeBackupOperations? _operations;
    private readonly ILatticeBackupApiCredentialBridge _credentialBridge;
    private readonly ILatticeBackupApiAuthSchemeSource _authSchemeSource;
    private readonly IOptions<LatticeBackupApiGrpcOptions> _options;
    private readonly ILogger<LatticeBackupGrpcService> _logger;

    /// <summary>
    /// Initialises the service. The <paramref name="methods"/> parameter is
    /// unused in the body but load-bearing on the constructor: resolving it
    /// forces the DI container to build the <see cref="LatticeBackupGrpcMethods"/>
    /// singleton (whose factory populates
    /// <see cref="LatticeBackupGrpcMethodsHolder.Current"/>) before this service
    /// resolves, so the static <see cref="LatticeBackupGrpcServiceBase.BindService"/>
    /// hook always observes a populated holder.
    /// </summary>
    public LatticeBackupGrpcService(
        LatticeBackupGrpcMethods methods,
        ILatticeBackupControl control,
        ILatticeBackupApiCredentialBridge credentialBridge,
        ILatticeBackupApiAuthSchemeSource authSchemeSource,
        IOptions<LatticeBackupApiGrpcOptions> options,
        ILogger<LatticeBackupGrpcService> logger,
        ILatticeBackupOperations? operations = null)
    {
        ArgumentNullException.ThrowIfNull(methods);
        ArgumentNullException.ThrowIfNull(control);
        ArgumentNullException.ThrowIfNull(credentialBridge);
        ArgumentNullException.ThrowIfNull(authSchemeSource);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _control = control;
        // A host that registered only the control facade keeps working: the default
        // facade implements both interfaces, and a custom one that does not leaves
        // the accept-then-poll RPCs answering Unimplemented rather than failing the
        // whole service at construction.
        _operations = operations ?? control as ILatticeBackupOperations;
        _credentialBridge = credentialBridge;
        _authSchemeSource = authSchemeSource;
        _options = options;
        _logger = logger;
    }

    /// <summary>
    /// Lifts the caller's asserted active tenant onto the ambient
    /// <see cref="LatticeActiveTenantContext"/> for the duration of the call, so
    /// this facade's tenant-scoped name resolution sees the caller's tenant rather
    /// than the reserved default. Returns <see langword="null"/> (no scope, no
    /// allocation) when no tenant is asserted, so a tenancy-off cluster is
    /// unchanged. The assertion is re-validated against the caller's own
    /// membership downstream; this seam only carries it.
    /// </summary>
    private IDisposable? StampActiveTenant(ServerCallContext context)
        => LatticeActiveTenantAssertion.Stamp(
            context,
            static (ctx, name) => ctx.RequestHeaders?.GetValue(name),
            _options.Value.ActiveTenantHeaderName);

    /// <summary>
    /// Bridges the caller identity on <paramref name="context"/> into the ambient
    /// <see cref="LatticeCredentialContext"/> for the duration of the returned
    /// scope, so the backup engine's own fail-closed access gate resolves the
    /// caller's subject. Returns <see langword="null"/> (no scope) when the call
    /// carries no credential, leaving the caller anonymous. This is orthogonal
    /// to, and runs after, the transport-level
    /// <see cref="ILatticeBackupApiAuthorizer"/> gate.
    /// </summary>
    private IDisposable? StampCallerCredential(ServerCallContext context)
    {
        var credential = _credentialBridge.Resolve(context);
        return credential is null ? null : LatticeCredentialContext.With(credential);
    }





    /// <inheritdoc />
    public override Task<BackupScheduleResponse> ScheduleBackup(BackupScheduleRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            var interval = TimeSpan.FromTicks(req.IntervalTicks);
            await control
                .ScheduleBackupAsync(new LatticeBackupScheduleRequest(req.Scope, req.Incremental, interval), ct)
                .ConfigureAwait(false);

            // Mirror the scheduler's clamp so the caller learns the cadence that
            // was actually registered when a sub-minimum interval was rounded up.
            var effective = interval < LatticeBackupScheduleOptions.MinimumInterval
                ? LatticeBackupScheduleOptions.MinimumInterval
                : interval;
            return new BackupScheduleResponse { Scheduled = true, EffectiveIntervalTicks = effective.Ticks };
        });

    /// <inheritdoc />
    public override Task<BackupCancelScheduleResponse> CancelSchedule(BackupCancelScheduleRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            await control.CancelScheduleAsync(req.Scope, req.Incremental, ct).ConfigureAwait(false);
            return new BackupCancelScheduleResponse();
        });

    /// <inheritdoc />
    public override Task<BackupScopeStatusResponse> GetScopeStatus(BackupScopeStatusRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            var status = await control.GetScopeStatusAsync(req.Scope, ct).ConfigureAwait(false);
            return status is null ? new BackupScopeStatusResponse { Found = false } : ToScopeStatusResponse(status);
        });

    /// <inheritdoc />
    public override Task<BackupSetScheduleStatusResponse> ScheduleBackupSet(BackupSetScheduleRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => InvokeSetScheduleAsync(control, req, ct, static async (c, r, t) =>
        {
            var status = await c.ScheduleBackupSetAsync(r.Request, t).ConfigureAwait(false);
            return new BackupSetScheduleStatusResponse { Found = true, Status = status };
        }));

    /// <inheritdoc />
    public override Task<BackupSetScheduleActionResponse> CancelBackupSetSchedule(BackupSetScheduleNameRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => InvokeSetScheduleAsync(control, req, ct, static async (c, r, t) =>
            new BackupSetScheduleActionResponse { Result = await c.CancelBackupSetScheduleAsync(r.Name, t).ConfigureAwait(false) }));

    /// <inheritdoc />
    public override Task<BackupSetScheduleActionResponse> RemoveBackupSetSchedule(BackupSetScheduleRemoveRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => InvokeSetScheduleAsync(control, req, ct, static async (c, r, t) =>
            new BackupSetScheduleActionResponse
            {
                Result = await c.RemoveBackupSetScheduleAsync(r.Name, r.DeleteRetainedSets, t).ConfigureAwait(false),
            }));

    /// <inheritdoc />
    public override Task<BackupSetScheduleStatusResponse> GetBackupSetScheduleStatus(BackupSetScheduleNameRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => InvokeSetScheduleAsync(control, req, ct, static async (c, r, t) =>
        {
            var status = await c.GetBackupSetScheduleStatusAsync(r.Name, t).ConfigureAwait(false);
            return new BackupSetScheduleStatusResponse { Found = status is not null, Status = status };
        }));

    /// <inheritdoc />
    public override Task<BackupSetScheduleListResponse> ListBackupSetSchedules(BackupSetScheduleListRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => InvokeSetScheduleAsync(control, req, ct, static async (c, _, t) =>
            new BackupSetScheduleListResponse { Schedules = await c.ListBackupSetSchedulesAsync(t).ConfigureAwait(false) }));

    /// <inheritdoc />
    public override Task<BackupSetScheduleActionResponse> RunBackupSetScheduleNow(BackupSetScheduleNameRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => InvokeSetScheduleAsync(control, req, ct, static async (c, r, t) =>
            new BackupSetScheduleActionResponse { Result = await c.RunBackupSetScheduleNowAsync(r.Name, t).ConfigureAwait(false) }));

    /// <inheritdoc />
    public override Task<BackupSetScheduleProgressResponse> GetBackupSetScheduleProgress(BackupSetScheduleNameRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => InvokeSetScheduleAsync(control, req, ct, static async (c, r, t) =>
        {
            try
            {
                var progress = await c.GetBackupSetScheduleProgressAsync(r.Name, t).ConfigureAwait(false);
                return new BackupSetScheduleProgressResponse { Found = true, Progress = progress };
            }
            catch (KeyNotFoundException)
            {
                // A missing schedule answers Found = false, as the status read does.
                return new BackupSetScheduleProgressResponse { Found = false };
            }
        }));

    /// <summary>
    /// Runs one backup-set schedule verb, surfacing a facade that does not support
    /// backup-set schedules (the interface default throws
    /// <see cref="NotSupportedException"/>) as <see cref="StatusCode.Unimplemented"/>
    /// rather than the opaque <see cref="StatusCode.Internal"/>. Every other
    /// exception reaches the shared mapping in <c>InvokeAsync</c> unchanged.
    /// </summary>
    private static async Task<TResponse> InvokeSetScheduleAsync<TRequest, TResponse>(
        ILatticeBackupControl control,
        TRequest request,
        CancellationToken cancellationToken,
        Func<ILatticeBackupControl, TRequest, CancellationToken, Task<TResponse>> call)
    {
        try
        {
            return await call(control, request, cancellationToken).ConfigureAwait(false);
        }
        catch (NotSupportedException ex)
        {
            throw new RpcException(new Status(StatusCode.Unimplemented, ex.Message));
        }
    }

    /// <inheritdoc />
    public override Task<BackupCatalogPage> ListBackups(BackupCatalogRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ListBackupsAsync(req, ct));

    /// <inheritdoc />
    public override async Task StreamBackups(
        BackupStreamRequest request,
        IServerStreamWriter<BackupManifest> responseStream,
        ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(responseStream);
        ArgumentNullException.ThrowIfNull(context);

        using var credentialScope = StampCallerCredential(context);
        using var activeTenantScope = StampActiveTenant(context);

        try
        {
            await foreach (var manifest in _control
                .StreamBackupsAsync(context.CancellationToken)
                .ConfigureAwait(false))
            {
                await responseStream.WriteAsync(manifest).ConfigureAwait(false);
            }
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            // Client tore down the stream; a clean return ends it.
        }
        catch (LatticeAuthorizationDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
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
        // The tenant-scoped backup boundary refusing a tree outside the caller's
        // namespace is the same authorization outcome by a different name. It
        // derives from InvalidOperationException and no clause here catches that,
        // so without this it reads to the caller as an internal fault rather than
        // the deliberate isolation decision it is.
        catch (LatticeBackupTenantIsolationException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (LatticeSaturatedException saturatedEx)
        {
            // Storage back-pressure: the store refused the call on purpose and asks the
            // caller to back off. Report it as the canonical retryable "busy" code, as
            // the Data facade does, never as an opaque server fault (#5722).
            throw new RpcException(new Status(StatusCode.ResourceExhausted, saturatedEx.WriteOutcomeUnknown ? StorageFaultDetail : SaturatedDetail));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Api.Backup: gRPC catalog stream failed.");
            throw new RpcException(new Status(StatusCode.Internal, "The backup catalog stream failed."));
        }
    }

    /// <inheritdoc />
    public override Task<BackupChainResponse> DescribeBackup(BackupDescribeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            var description = await control.DescribeBackupAsync(req.BackupId, ct).ConfigureAwait(false);
            if (description is null)
            {
                return new BackupChainResponse { Found = false };
            }

            return new BackupChainResponse
            {
                Found = true,
                Manifest = description.Manifest,
                ChainBackupIds = description.ChainBackupIds,
            };
        });

    /// <inheritdoc />
    public override Task<BackupDeleteResponse> DeleteBackup(BackupDeleteRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            var deleted = await control.DeleteBackupAsync(req.BackupId, ct).ConfigureAwait(false);
            return new BackupDeleteResponse { Deleted = deleted };
        });


    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartBackup(BackupCaptureRequestMessage request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static (operations, req, ct) =>
            operations.StartBackupAsync(
                new LatticeBackupCaptureRequest(req.Name, req.Scope, req.PageSize), req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartIncrementalBackup(BackupIncrementalCaptureRequestMessage request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static (operations, req, ct) =>
            operations.StartIncrementalBackupAsync(
                new LatticeBackupIncrementalCaptureRequest(req.Name, req.Scope, req.BaseBackupId, req.PageSize),
                req.TrackingOperationId,
                ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartBackupSet(BackupSetCaptureRequestMessage request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static (operations, req, ct) =>
            operations.StartBackupSetAsync(
                new LatticeBackupSetCaptureRequest(req.Name, req.Scopes, req.CrossTreeConsistent, req.PageSize),
                req.TrackingOperationId,
                ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartRestore(RestoreRequestMessage request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static (operations, req, ct) =>
            operations.StartRestoreAsync(ToRestoreRequest(req), req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartColdRestore(RestoreRequestMessage request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static (operations, req, ct) =>
            operations.StartColdRestoreAsync(ToRestoreRequest(req), req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<BackupOperationStatusResponse> GetBackupOperationStatus(BackupOperationRequestMessage request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static async (operations, req, ct) =>
            new BackupOperationStatusResponse
            {
                Status = await operations.GetOperationStatusAsync(req.OperationId, ct).ConfigureAwait(false),
            });

    /// <inheritdoc />
    public override Task<LatticeOperationPage> ListBackupOperations(LatticeOperationListRequest request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static (operations, req, ct) => operations.ListOperationsAsync(req, ct));

    /// <inheritdoc />
    public override Task<BackupOperationStatusResponse> CancelBackupOperation(BackupOperationRequestMessage request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static async (operations, req, ct) =>
            new BackupOperationStatusResponse
            {
                Status = await operations.CancelOperationAsync(req.OperationId, ct).ConfigureAwait(false),
            });

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartBackupHealthCheck(BackupHealthCheckRequestMessage request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static (operations, req, ct) =>
            operations.StartBackupHealthCheckAsync(req.BackupId, req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartCatalogRebuild(BackupCatalogRebuildRequestMessage request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static (operations, req, ct) =>
            operations.StartCatalogRebuildAsync(req.TrackingOperationId, ct));

    /// <inheritdoc />
    public override Task<LatticeOperationHandle> StartCatalogScrub(BackupCatalogScrubRequestMessage request, ServerCallContext context)
        => InvokeAsync(Operations, request, context, static (operations, req, ct) =>
            operations.StartCatalogScrubAsync(req.PruneOrphans, req.TrackingOperationId, ct));

    private ILatticeBackupOperations Operations => _operations
        ?? throw new RpcException(new Status(
            StatusCode.Unimplemented,
            "This host registers no ILatticeBackupOperations, so the accept-then-poll backup operation RPCs are unavailable."));

    private static LatticeRestoreRequest ToRestoreRequest(RestoreRequestMessage req) =>
        new(req.BackupId, req.TargetTreeId, req.Scope, req.Mode, req.OperationId, req.ApplyBatchSize);

    /// <inheritdoc />
    public override Task<RevertRestoreResponse> RevertRestore(RestoreResponse request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            await control.RevertRestoreAsync(RestoreResponseMapping.ToRestoreResult(req), ct).ConfigureAwait(false);
            return new RevertRestoreResponse();
        });

    /// <inheritdoc />
    public override async Task ExportArtifact(
        ArtifactExportRequest request,
        IServerStreamWriter<ArtifactChunk> responseStream,
        ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(responseStream);
        ArgumentNullException.ThrowIfNull(context);

        using var credentialScope = StampCallerCredential(context);
        using var activeTenantScope = StampActiveTenant(context);

        try
        {
            await foreach (var chunk in _control
                .ExportArtifactAsync(request.BackupId, request.ArtifactId, context.CancellationToken)
                .ConfigureAwait(false))
            {
                // One bounded copy per chunk: the wire message carries a byte[]
                // (Orleans' array codec needs an array) while the facade yields
                // ReadOnlyMemory<byte>. Only a single chunk is materialised at a
                // time, so peak memory stays bounded regardless of artifact size.
                await responseStream.WriteAsync(new ArtifactChunk { Data = chunk.ToArray() }).ConfigureAwait(false);
            }
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            // Client tore down the stream; a clean return ends it.
        }
        catch (LatticeAuthorizationDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (KeyNotFoundException ex)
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
        // The tenant-scoped backup boundary refusing a tree outside the caller's
        // namespace is the same authorization outcome by a different name. It
        // derives from InvalidOperationException and no clause here catches that,
        // so without this it reads to the caller as an internal fault rather than
        // the deliberate isolation decision it is.
        catch (LatticeBackupTenantIsolationException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (LatticeSaturatedException saturatedEx)
        {
            // Storage back-pressure: the store refused the call on purpose and asks the
            // caller to back off. Report it as the canonical retryable "busy" code, as
            // the Data facade does, never as an opaque server fault (#5722).
            throw new RpcException(new Status(StatusCode.ResourceExhausted, saturatedEx.WriteOutcomeUnknown ? StorageFaultDetail : SaturatedDetail));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Api.Backup: gRPC artifact export for backup {BackupId} failed.", request.BackupId);
            throw new RpcException(new Status(StatusCode.Internal, "The backup artifact export failed."));
        }
    }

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
    public override Task<BackupScopeCapabilities> ProbeCapabilities(BackupCapabilityProbeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (control, req, ct) => control.ProbeCapabilitiesAsync(req.Scope, ct));

    /// <inheritdoc />
    public override Task<BackupHealthAvailabilityResponse> IsHealthMonitoringAvailable(BackupHealthAvailabilityRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            var available = await control.IsHealthMonitoringAvailableAsync(ct).ConfigureAwait(false);
            return new BackupHealthAvailabilityResponse { Available = available };
        });


    /// <inheritdoc />
    public override Task<BackupHealthReportResponse> GetBackupHealth(BackupHealthGetRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            var report = await control.GetBackupHealthAsync(req.BackupId, ct).ConfigureAwait(false);
            return report is null
                ? new BackupHealthReportResponse { Found = false }
                : new BackupHealthReportResponse { Found = true, Report = report };
        });

    /// <inheritdoc />
    public override Task<BackupHealthConfigureResponse> ConfigureBackupHealth(BackupHealthConfigureRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            var config = new BackupHealthConfig(req.MonitoringEnabled, TimeSpan.FromTicks(req.IntervalTicks));
            await control.ConfigureBackupHealthAsync(req.BackupId, config, ct).ConfigureAwait(false);
            return new BackupHealthConfigureResponse();
        });

    /// <inheritdoc />
    public override Task<BackupHealthConfigResponse> GetBackupHealthConfig(BackupHealthConfigGetRequestMessage request, ServerCallContext context)
        => InvokeAsync(request, context, static async (control, req, ct) =>
        {
            var config = await control.GetBackupHealthConfigAsync(req.BackupId, ct).ConfigureAwait(false);
            return config is null
                ? new BackupHealthConfigResponse { Found = false }
                : new BackupHealthConfigResponse { Found = true, Config = config };
        });

    private Task<TResponse> InvokeAsync<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeBackupControl, TRequest, CancellationToken, Task<TResponse>> handler)
        => InvokeAsync(_control, request, context, handler);

    private async Task<TResponse> InvokeAsync<TFacade, TRequest, TResponse>(
        TFacade facade,
        TRequest request,
        ServerCallContext context,
        Func<TFacade, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        using var credentialScope = StampCallerCredential(context);
        using var activeTenantScope = StampActiveTenant(context);

        try
        {
            return await handler(facade, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The backup control-API request was cancelled."));
        }
        catch (LatticeAuthorizationDeniedException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (KeyNotFoundException ex)
        {
            throw new RpcException(new Status(StatusCode.NotFound, ex.Message));
        }
        catch (LatticeRestoreValidationException ex)
        {
            // A restore failed its pre-apply trust-boundary validation (a missing
            // manifest or artifact, a digest mismatch, an out-of-scope request, a
            // coordinated restore refused before it starts because the target is
            // infeasible on the coordinator cluster or a peer is unreachable, or a
            // coordinated saga that aborted because a peer could not prepare).
            // It is a precondition failure, not an internal fault, and its message
            // is safe and actionable (it names backups / trees, no secrets), so
            // surface it as FailedPrecondition instead of the opaque Internal
            // below - the operator UI turns this into a clear, fixable message.
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (ArgumentException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (LatticeSaturatedException saturatedEx)
        {
            // Storage back-pressure (#5722); see the catalog stream above.
            throw new RpcException(new Status(StatusCode.ResourceExhausted, saturatedEx.WriteOutcomeUnknown ? StorageFaultDetail : SaturatedDetail));
        }
        catch (Exception ex) when (BackupReminderResilience.IsTransientReminderFailure(ex))
        {
            // A transient reminder-registry / storage failure (for example a
            // reminder-table registration racing the reminder service's async
            // startup, or timing out under load) leaked past the scheduler grain's
            // bounded retry. It is infrastructure-transient, not a genuine internal
            // fault, so surface it as the retryable Unavailable with a correlation
            // id the operator can tie to the logged server exception - never the
            // exception's own message, which may carry internal detail.
            var correlationId = Guid.NewGuid().ToString("N");
            _logger.LogWarning(
                ex,
                "Api.Backup: gRPC call to {Method} hit a transient infrastructure failure (correlationId {CorrelationId}).",
                context.Method, correlationId);
            throw new RpcException(new Status(
                StatusCode.Unavailable,
                $"The backup control-API request failed transiently; retry. (ref: {correlationId})"));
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
        // The tenant-scoped backup boundary refusing a tree outside the caller's
        // namespace is the same authorization outcome by a different name. It
        // derives from InvalidOperationException and no clause here catches that,
        // so without this it reads to the caller as an internal fault rather than
        // the deliberate isolation decision it is.
        catch (LatticeBackupTenantIsolationException ex)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.Backup: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            // Attach a correlation id so an operator can tie this opaque client-side
            // failure to the fully-logged server exception; the surfaced message
            // stays opaque and leaks no internal detail.
            var correlationId = Guid.NewGuid().ToString("N");
            _logger.LogError(
                ex, "Api.Backup: gRPC call to {Method} failed (correlationId {CorrelationId}).",
                context.Method, correlationId);
            throw new RpcException(new Status(
                StatusCode.Internal,
                $"The backup control-API request failed. (ref: {correlationId})"));
        }
    }

    private static BackupCaptureResponse ToCaptureResponse(LatticeBackupCaptureResult result) =>
        new() { BackupId = result.BackupId, Manifest = result.Manifest };

    private static BackupSetCaptureResponse ToSetCaptureResponse(LatticeBackupSetCaptureResult result) =>
        new()
        {
            SetManifest = result.SetManifest,
            Members = result.Members.Select(ToCaptureResponse).ToList(),
        };

    private static BackupScopeStatusResponse ToScopeStatusResponse(BackupScopeStatus status) =>
        new()
        {
            Found = true,
            Scope = status.Scope,
            FullScheduleRegistered = status.FullScheduleRegistered,
            IncrementalScheduleRegistered = status.IncrementalScheduleRegistered,
            LastFullRunUtc = status.LastFullRunUtc,
            LastFullSuccessUtc = status.LastFullSuccessUtc,
            LastIncrementalRunUtc = status.LastIncrementalRunUtc,
            LastIncrementalSuccessUtc = status.LastIncrementalSuccessUtc,
            LastRunOutcome = status.LastRunOutcome,
            ChainDepth = status.ChainDepth,
            RuntimeFullBackupIntervalTicks = status.RuntimeFullBackupInterval?.Ticks,
            RuntimeIncrementalBackupIntervalTicks = status.RuntimeIncrementalBackupInterval?.Ticks,
        };
}
