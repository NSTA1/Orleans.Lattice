using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Runtime;

namespace Orleans.Lattice.Api.Apps.Grpc;

internal sealed class LatticeAppBridgeGrpcService(
    ILatticeAppBridge bridge,
    ILatticeAppsApiCredentialBridge credentialBridge,
    IOptions<LatticeAppsApiGrpcOptions> options,
    ILogger<LatticeAppBridgeGrpcService> logger)
{
    private static readonly AppsEmptyRequest Acknowledged = new();

    public async Task<AppsBridgeGetResponse> Get(AppsBridgeKeyRequest request, ServerCallContext context)
        => new() { Value = await InvokeAsync(request, context,
            static (b, r, ct) => b.GetAsync(r.Target, r.Key, ct)).ConfigureAwait(false) };

    public Task<AppBridgePage> Scan(AppsBridgeScanRequest request, ServerCallContext context)
        => InvokeAsync(request, context,
            static (b, r, ct) => b.ScanAsync(r.Target, r.Prefix, r.PageSize, r.Continuation, ct));

    public async Task<AppsEmptyRequest> Set(AppsBridgeSetRequest request, ServerCallContext context)
    {
        await InvokeAsync(request, context, static (b, r, ct) => b.SetAsync(r.Target, r.Key, r.Value, ct)).ConfigureAwait(false);
        return Acknowledged;
    }

    public async Task<AppsBridgeDeleteResponse> Delete(AppsBridgeKeyRequest request, ServerCallContext context)
        => new() { Deleted = await InvokeAsync(request, context,
            static (b, r, ct) => b.DeleteAsync(r.Target, r.Key, ct)).ConfigureAwait(false) };

    // The write verb returns no value; this twin keeps its catch ladder identical to the one below without a
    // second async state machine per write.
    private async Task InvokeAsync<TRequest>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeAppBridge, TRequest, CancellationToken, Task> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        try
        {
            using var credentialScope = LatticeCredentialContext.With(credentialBridge.Resolve(context));
            using var tenantScope = StampActiveTenant(context);
            await handler(bridge, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The app bridge request was cancelled."));
        }
        catch (AppBridgeException ex)
        {
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(ex.Failure));
        }
        catch (LatticeAuthorizationDeniedException)
        {
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Denied));
        }
        catch (LatticeTenantAccessDeniedException)
        {
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Denied));
        }
        catch (LatticeSaturatedException)
        {
            // Storage back-pressure (#5723): the bridge's retryable failure, named so the saturation gate sees it.
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (TimeoutException ex)
        {
            // A grain-call timeout (#5742). The bridge's closed failure vocabulary has no outcome-unknown code, so it
            // is sent as the retryable Unavailable, but logged as the transient fault it is rather than as an error.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): transient, sent as the retryable Unavailable.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost mid-read (#5742): transient, sent as the retryable Unavailable.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Api.Apps: gRPC call to {Method} failed.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
    }
    private IDisposable? StampActiveTenant(ServerCallContext context)
        => LatticeActiveTenantAssertion.Stamp(
            context, static (c, name) => c.RequestHeaders.GetValue(name), options.Value.ActiveTenantHeaderName);

    // A bridge failure is sent as its status code with the fixed message for that code, and anything else maps
    // to a fixed status, so no facade or data-path message reaches the wire.
    private async Task<TResponse> InvokeAsync<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeAppBridge, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        try
        {
            using var credentialScope = LatticeCredentialContext.With(credentialBridge.Resolve(context));
            using var tenantScope = StampActiveTenant(context);
            return await handler(bridge, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The app bridge request was cancelled."));
        }
        catch (AppBridgeException ex)
        {
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(ex.Failure));
        }
        catch (LatticeAuthorizationDeniedException)
        {
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Denied));
        }
        catch (LatticeTenantAccessDeniedException)
        {
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Denied));
        }
        catch (LatticeSaturatedException)
        {
            // Storage back-pressure (#5723): the bridge's retryable failure, named so the saturation gate sees it.
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (TimeoutException ex)
        {
            // A grain-call timeout (#5742). The bridge's closed failure vocabulary has no outcome-unknown code, so it
            // is sent as the retryable Unavailable, but logged as the transient fault it is rather than as an error.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6611). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6611, #5458). The purge tail settles within about a minute, so Unavailable.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6611). Unavailable lets the client fail over or retry later.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): transient, sent as the retryable Unavailable.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost mid-read (#5742): transient, sent as the retryable Unavailable.
            logger.LogWarning(ex, "Api.Apps: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Api.Apps: gRPC call to {Method} failed.", context.Method);
            throw new RpcException(AppBridgeGrpcStatus.ToStatus(AppBridgeFailure.Unavailable));
        }
    }
}
