using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Runtime;

namespace Orleans.Lattice.Api.Apps.Grpc;

internal sealed class LatticeAppsGrpcService(
    ILatticeAppsControl control,
    ILatticeAppsApiCredentialBridge credentialBridge,
    ILatticeAppsApiAuthSchemeSource authSchemeSource,
    IOptions<LatticeAppsApiGrpcOptions> options,
    ILogger<LatticeAppsGrpcService> logger,
    ILatticeAppRoleBindings? roleBindings = null)
{
    // A host whose app-control facade predates role re-binding leaves it unregistered; the
    // RPC then answers Unimplemented rather than failing the whole service's activation.
    private readonly ILatticeAppRoleBindings? _roleBindings = roleBindings ?? control as ILatticeAppRoleBindings;

    public Task<AppRoleBindingsReport> UpdateRoleBindings(AppRoleBindingsUpdate request, ServerCallContext context)
    {
        if (_roleBindings is not { } bindings)
        {
            throw new RpcException(new Status(StatusCode.Unimplemented, "App role re-binding is not served by this host."));
        }

        return InvokeAsync(request, context, bindings, static (b, r, ct) => b.UpdateRoleBindingsAsync(r, ct));
    }

    public Task<AppLifecycleResult> Install(AppInstallRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (c, r, ct) => c.InstallAsync(r, ct));

    public Task<AppLifecycleResult> Enable(AppsSlugRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (c, r, ct) => c.EnableAsync(r.Slug, ct));

    public Task<AppLifecycleResult> Disable(AppsSlugRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (c, r, ct) => c.DisableAsync(r.Slug, ct));

    public Task<AppLifecycleResult> Uninstall(AppsSlugRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (c, r, ct) => c.UninstallAsync(r.Slug, ct));

    public Task<AppCatalog> List(AppsEmptyRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (c, _, ct) => c.ListAsync(ct));

    public async Task<AppsDescribeResponse> Describe(AppsDescribeRequest request, ServerCallContext context)
        => new() { Descriptor = await InvokeAsync(request, context,
            static (c, r, ct) => c.DescribeAsync(r.Slug, r.Version, ct)).ConfigureAwait(false) };

    public async Task<AppsConsentResponse> GetConsent(AppsSlugRequest request, ServerCallContext context)
        => new() { Consent = await InvokeAsync(request, context,
            static (c, r, ct) => c.GetConsentAsync(r.Slug, ct)).ConfigureAwait(false) };

    public Task<AppConsentReport> UpdateConsent(AppConsentUpdate request, ServerCallContext context)
        => InvokeAsync(request, context, static (c, r, ct) => c.UpdateConsentAsync(r, ct));

    public Task<LatticeAppsCapabilities> GetCapabilities(AppsEmptyRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (c, _, ct) => c.GetCapabilitiesAsync(ct));

    public Task<AuthSchemeAdvertisement> GetAuthScheme(AuthSchemeAdvertisementRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        try
        {
            return Task.FromResult(authSchemeSource.GetAdvertisement());
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Api.Apps: auth-scheme discovery failed.");
            throw new RpcException(new Status(StatusCode.Internal, "App-control auth-scheme discovery failed."));
        }
    }

    private IDisposable? StampActiveTenant(ServerCallContext context)
        => LatticeActiveTenantAssertion.Stamp(
            context, static (c, name) => c.RequestHeaders.GetValue(name), options.Value.ActiveTenantHeaderName);

    private Task<TResponse> InvokeAsync<TRequest, TResponse>(
        TRequest request, ServerCallContext context,
        Func<ILatticeAppsControl, TRequest, CancellationToken, Task<TResponse>> handler)
        => InvokeAsync(request, context, control, handler);

    private async Task<TResponse> InvokeAsync<TFacade, TRequest, TResponse>(
        TRequest request, ServerCallContext context, TFacade facade,
        Func<TFacade, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        try
        {
            using var credentialScope = LatticeCredentialContext.With(credentialBridge.Resolve(context));
            using var tenantScope = StampActiveTenant(context);
            return await handler(facade, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The app-control request was cancelled."));
        }
        catch (LatticeAuthorizationDeniedException)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, "App-control permission was denied."));
        }
        catch (LatticeTenantAccessDeniedException)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, "The asserted tenant is not permitted."));
        }
        catch (ArgumentException ex)
        {
            logger.LogWarning(ex, "Api.Apps: invalid request to {Method}.", context.Method);
            throw new RpcException(new Status(StatusCode.InvalidArgument, "The app-control request is invalid."));
        }
        catch (KeyNotFoundException)
        {
            throw new RpcException(new Status(StatusCode.NotFound, "The requested app or version was not found."));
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
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (InvalidOperationException ex)
        {
            logger.LogWarning(ex, "Api.Apps: precondition failed for {Method}.", context.Method);
            throw new RpcException(new Status(StatusCode.FailedPrecondition, "The app-control precondition was not met."));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            // Even custom facade failures must not disclose composed physical tree ids.
            logger.LogError(ex, "Api.Apps: gRPC call to {Method} failed.", context.Method);
            throw new RpcException(new Status(StatusCode.Internal, "The app-control request failed."));
        }
    }
}
