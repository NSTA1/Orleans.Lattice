using System.Globalization;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using Orleans.Runtime;

namespace Orleans.Lattice.Api.Data.Grpc;

/// <summary>
/// Abstract base for the write-capable data-API gRPC service. Carries the
/// <see cref="BindServiceMethodAttribute"/> that <c>Grpc.AspNetCore</c> reflects
/// against to discover and register the eleven unary RPCs (<c>Set</c>,
/// <c>Delete</c>, <c>SetManyAtomic</c>, <c>SetManyAtomicCrossTree</c>,
/// <c>Get</c>, <c>ReadRange</c>, <c>DeleteRange</c>, <c>SetMany</c>,
/// <c>CrdtWrite</c>, <c>CrdtRead</c>, <c>ProbeCapabilities</c>).
/// </summary>
/// <remarks>
/// The base/derived split mirrors the codegen shape <c>Grpc.Tools</c> produces
/// for a <c>.proto</c> service: the base type bears the binding metadata the
/// binder discovers, and the derived type is the concrete implementation
/// resolved from DI per request. <c>Grpc.AspNetCore</c> calls
/// <see cref="BindService"/> once at startup with a <see langword="null"/>
/// instance to record method metadata, then resolves the actual instance per
/// request.
/// </remarks>
[BindServiceMethod(typeof(LatticeDataApiGrpcServiceBase), nameof(BindService))]
internal abstract class LatticeDataApiGrpcServiceBase
{
    /// <summary>Writes a value at a key. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<DataSetResponse> Set(DataSetRequest request, ServerCallContext context);

    /// <summary>Deletes a key. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<DataDeleteResponse> Delete(DataDeleteRequest request, ServerCallContext context);

    /// <summary>Commits a single-tree atomic batch. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<DataAtomicResponse> SetManyAtomic(DataAtomicRequest request, ServerCallContext context);

    /// <summary>Commits a cross-tree atomic batch. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<DataCrossTreeResponse> SetManyAtomicCrossTree(DataCrossTreeRequest request, ServerCallContext context);

    /// <summary>Reads a value at a key. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<DataReadResult> Get(DataGetRequest request, ServerCallContext context);

    /// <summary>Reads one page of a bounded range. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<DataRangePage> ReadRange(DataRangeRequest request, ServerCallContext context);

    /// <summary>Deletes a bounded range of keys. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<DataRangeDeleteResult> DeleteRange(DataRangeDeleteRequest request, ServerCallContext context);

    /// <summary>Commits a non-atomic bulk write. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<DataSetManyResponse> SetMany(DataSetManyRequest request, ServerCallContext context);

    /// <summary>Applies a typed CRDT write. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<CrdtWriteResponse> CrdtWrite(CrdtWriteRequest request, ServerCallContext context);

    /// <summary>Reads a typed CRDT logical value. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<CrdtReadResponse> CrdtRead(CrdtReadRequest request, ServerCallContext context);

    /// <summary>Probes the caller's write capabilities. Implemented in <see cref="LatticeDataApiGrpcService"/>.</summary>
    public abstract Task<LatticeDataCapabilities> ProbeCapabilities(DataProbeRequest request, ServerCallContext context);

    /// <summary>Streams non-atomic upserts: writes each batch frame through the facade, answers its outcome, and the totals on the client's half-close.</summary>
    public abstract Task StreamSetMany(
        IAsyncStreamReader<DataSetManyStreamRequest> requestStream,
        IServerStreamWriter<DataSetManyStreamResponse> responseStream,
        ServerCallContext context);

    /// <summary>
    /// gRPC binding hook invoked by <c>Grpc.AspNetCore</c>. Called once at
    /// startup with <paramref name="serviceImpl"/> set to <see langword="null"/>
    /// to record method metadata; the actual service instance is resolved per
    /// request from DI.
    /// </summary>
    public static void BindService(ServiceBinderBase binder, LatticeDataApiGrpcServiceBase? serviceImpl)
    {
        ArgumentNullException.ThrowIfNull(binder);

        var methods = LatticeDataApiGrpcMethodsHolder.Current
            ?? throw new InvalidOperationException(
                "LatticeDataApiGrpcMethodsHolder.Current was not initialised before BindService. "
                + $"Ensure {nameof(LatticeDataApiGrpcServiceCollectionExtensions.AddLatticeDataApiGrpc)} ran and that "
                + $"{nameof(LatticeDataApiGrpcServiceCollectionExtensions.MapLatticeDataApiGrpc)} pre-resolved "
                + "LatticeDataApiGrpcMethods before Grpc.AspNetCore reflected on the service type.");

        if (serviceImpl is null)
        {
            binder.AddMethod(methods.Set, (UnaryServerMethod<DataSetRequest, DataSetResponse>?)null);
            binder.AddMethod(methods.Delete, (UnaryServerMethod<DataDeleteRequest, DataDeleteResponse>?)null);
            binder.AddMethod(methods.SetManyAtomic, (UnaryServerMethod<DataAtomicRequest, DataAtomicResponse>?)null);
            binder.AddMethod(methods.SetManyAtomicCrossTree, (UnaryServerMethod<DataCrossTreeRequest, DataCrossTreeResponse>?)null);
            binder.AddMethod(methods.Get, (UnaryServerMethod<DataGetRequest, DataReadResult>?)null);
            binder.AddMethod(methods.ReadRange, (UnaryServerMethod<DataRangeRequest, DataRangePage>?)null);
            binder.AddMethod(methods.DeleteRange, (UnaryServerMethod<DataRangeDeleteRequest, DataRangeDeleteResult>?)null);
            binder.AddMethod(methods.SetMany, (UnaryServerMethod<DataSetManyRequest, DataSetManyResponse>?)null);
            binder.AddMethod(methods.CrdtWrite, (UnaryServerMethod<CrdtWriteRequest, CrdtWriteResponse>?)null);
            binder.AddMethod(methods.CrdtRead, (UnaryServerMethod<CrdtReadRequest, CrdtReadResponse>?)null);
            binder.AddMethod(methods.ProbeCapabilities, (UnaryServerMethod<DataProbeRequest, LatticeDataCapabilities>?)null);
            binder.AddMethod(methods.StreamSetMany, (DuplexStreamingServerMethod<DataSetManyStreamRequest, DataSetManyStreamResponse>?)null);
            return;
        }

        binder.AddMethod(methods.Set, new UnaryServerMethod<DataSetRequest, DataSetResponse>(serviceImpl.Set));
        binder.AddMethod(methods.Delete, new UnaryServerMethod<DataDeleteRequest, DataDeleteResponse>(serviceImpl.Delete));
        binder.AddMethod(methods.SetManyAtomic, new UnaryServerMethod<DataAtomicRequest, DataAtomicResponse>(serviceImpl.SetManyAtomic));
        binder.AddMethod(methods.SetManyAtomicCrossTree, new UnaryServerMethod<DataCrossTreeRequest, DataCrossTreeResponse>(serviceImpl.SetManyAtomicCrossTree));
        binder.AddMethod(methods.Get, new UnaryServerMethod<DataGetRequest, DataReadResult>(serviceImpl.Get));
        binder.AddMethod(methods.ReadRange, new UnaryServerMethod<DataRangeRequest, DataRangePage>(serviceImpl.ReadRange));
        binder.AddMethod(methods.DeleteRange, new UnaryServerMethod<DataRangeDeleteRequest, DataRangeDeleteResult>(serviceImpl.DeleteRange));
        binder.AddMethod(methods.SetMany, new UnaryServerMethod<DataSetManyRequest, DataSetManyResponse>(serviceImpl.SetMany));
        binder.AddMethod(methods.CrdtWrite, new UnaryServerMethod<CrdtWriteRequest, CrdtWriteResponse>(serviceImpl.CrdtWrite));
        binder.AddMethod(methods.CrdtRead, new UnaryServerMethod<CrdtReadRequest, CrdtReadResponse>(serviceImpl.CrdtRead));
        binder.AddMethod(methods.ProbeCapabilities, new UnaryServerMethod<DataProbeRequest, LatticeDataCapabilities>(serviceImpl.ProbeCapabilities));
        binder.AddMethod(methods.StreamSetMany, new DuplexStreamingServerMethod<DataSetManyStreamRequest, DataSetManyStreamResponse>(serviceImpl.StreamSetMany));
    }
}

/// <summary>
/// Server-side implementation of the data-API gRPC service. Adapts each unary
/// RPC onto the transport-agnostic <see cref="ILatticeDataApi"/> facade, stamps
/// the caller identity onto the ambient credential context so the gated
/// <see cref="ILattice"/> surface enforces per-tree / per-key authorization, and
/// maps a gate denial onto <see cref="StatusCode.PermissionDenied"/> carrying
/// only the non-sensitive tree / operation / subject / reason fields (never a
/// value) as response trailers. An admission refusal maps to
/// <see cref="StatusCode.ResourceExhausted"/> carrying the breached quota
/// dimension on the same terms.
/// </summary>
internal sealed class LatticeDataApiGrpcService : LatticeDataApiGrpcServiceBase
{
    /// <summary>Trailer key carrying the denied tree id.</summary>
    internal const string DeniedTreeTrailer = "lattice-denied-tree";

    /// <summary>Trailer key carrying the denied operation.</summary>
    internal const string DeniedOperationTrailer = "lattice-denied-operation";

    /// <summary>Trailer key carrying the denied caller's subject id.</summary>
    internal const string DeniedSubjectTrailer = "lattice-denied-subject";

    /// <summary>Trailer key carrying the gate's denial reason.</summary>
    internal const string DeniedReasonTrailer = "lattice-denied-reason";

    /// <summary>
    /// Trailer key carrying the breached quota dimension (<c>keys</c>,
    /// <c>bytes</c>, <c>memory</c>, <c>trees</c>, or <c>ops-per-second</c>), so a
    /// client can branch on it without parsing the status message.
    /// </summary>
    internal const string QuotaDimensionTrailer = "lattice-quota-dimension";

    /// <summary>Trailer key carrying the tree whose admission quota was breached.</summary>
    internal const string QuotaTreeTrailer = "lattice-quota-tree";

    /// <summary>
    /// Trailer key carrying the observed value on the breached dimension at the
    /// moment the write was refused. Omitted for a dimension that carries no
    /// numeric ceiling.
    /// </summary>
    internal const string QuotaCurrentTrailer = "lattice-quota-current";

    /// <summary>
    /// Trailer key carrying the configured ceiling on the breached dimension.
    /// Omitted for a dimension that carries no numeric ceiling.
    /// </summary>
    internal const string QuotaLimitTrailer = "lattice-quota-limit";

    private readonly ILatticeDataApi _dataApi;
    private readonly ILatticeDataApiCredentialBridge _credentialBridge;
    private readonly ILatticeDataApiActiveTenantBridge _activeTenantBridge;
    private readonly ILogger<LatticeDataApiGrpcService> _logger;

    /// <summary>
    /// Initialises the service. The <paramref name="methods"/> parameter is
    /// unused in the body but load-bearing on the constructor: resolving it
    /// forces the DI container to build the <see cref="LatticeDataApiGrpcMethods"/>
    /// singleton (whose factory populates
    /// <see cref="LatticeDataApiGrpcMethodsHolder.Current"/>) before this service
    /// resolves, so the static <see cref="LatticeDataApiGrpcServiceBase.BindService"/>
    /// hook always observes a populated holder.
    /// </summary>
    public LatticeDataApiGrpcService(
        LatticeDataApiGrpcMethods methods,
        ILatticeDataApi dataApi,
        ILatticeDataApiCredentialBridge credentialBridge,
        ILatticeDataApiActiveTenantBridge activeTenantBridge,
        ILogger<LatticeDataApiGrpcService> logger)
    {
        ArgumentNullException.ThrowIfNull(methods);
        ArgumentNullException.ThrowIfNull(dataApi);
        ArgumentNullException.ThrowIfNull(credentialBridge);
        ArgumentNullException.ThrowIfNull(activeTenantBridge);
        ArgumentNullException.ThrowIfNull(logger);

        _dataApi = dataApi;
        _credentialBridge = credentialBridge;
        _activeTenantBridge = activeTenantBridge;
        _logger = logger;
    }

    /// <summary>
    /// Bridges the caller identity on <paramref name="context"/> into the ambient
    /// <see cref="LatticeCredentialContext"/> for the duration of the returned
    /// scope, so the gated data-plane surface resolves the caller's subject and
    /// authorizes the mutation or read. Returns <see langword="null"/> (no scope)
    /// when the call carries no credential, leaving the caller anonymous -
    /// fail-closed on every mutation and read. This is orthogonal to, and runs
    /// after, the transport-level <see cref="ILatticeDataApiAuthorizer"/> gate.
    /// </summary>
    private IDisposable? StampCallerCredential(ServerCallContext context)
    {
        var credential = _credentialBridge.Resolve(context);
        return credential is null ? null : LatticeCredentialContext.With(credential);
    }

    /// <summary>
    /// Lifts the caller's asserted active tenant on <paramref name="context"/>
    /// into the ambient <see cref="LatticeActiveTenantContext"/> for the duration
    /// of the returned scope, so the tenant-aware data plane (the per-tenant write
    /// admission / quota controller consulted inside the grain, and tenant-scoped
    /// tree resolution) sees the caller's tenant rather than the reserved default.
    /// The stamped tenant flows to the grain on the outgoing call's Orleans
    /// <see cref="Orleans.Runtime.RequestContext"/>. Returns <see langword="null"/>
    /// (no scope, no allocation) when the call asserts no tenant, so a call on a
    /// tenancy-off cluster is byte-for-byte unchanged. The asserted tenant is
    /// re-validated against the caller's subject membership downstream; this seam
    /// only carries the assertion.
    /// </summary>
    private IDisposable? StampActiveTenant(ServerCallContext context)
    {
        var tenant = _activeTenantBridge.Resolve(context);
        return tenant is null ? null : LatticeActiveTenantContext.With(tenant);
    }

    /// <inheritdoc />
    public override Task<DataSetResponse> Set(DataSetRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (api, req, ct) =>
        {
            await api.SetAsync(req.TreeId, req.Key, req.Value, ct).ConfigureAwait(false);
            return new DataSetResponse();
        });

    /// <inheritdoc />
    public override Task<DataDeleteResponse> Delete(DataDeleteRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (api, req, ct) =>
        {
            var removed = await api.DeleteAsync(req.TreeId, req.Key, ct).ConfigureAwait(false);
            return new DataDeleteResponse { Removed = removed };
        });

    /// <inheritdoc />
    public override Task<DataAtomicResponse> SetManyAtomic(DataAtomicRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (api, req, ct) =>
        {
            await api.SetManyAtomicAsync(req.TreeId, req.Batch, req.OperationId, ct).ConfigureAwait(false);
            return new DataAtomicResponse();
        });

    /// <inheritdoc />
    public override Task<DataCrossTreeResponse> SetManyAtomicCrossTree(DataCrossTreeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (api, req, ct) =>
        {
            var outcome = await api.SetManyAtomicCrossTreeAsync(req.Batches, req.OperationId, ct).ConfigureAwait(false);
            return new DataCrossTreeResponse { Outcome = outcome };
        });

    /// <inheritdoc />
    public override Task<DataReadResult> Get(DataGetRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (api, req, ct) => api.GetAsync(req.TreeId, req.Key, ct));

    /// <inheritdoc />
    public override Task<DataRangePage> ReadRange(DataRangeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (api, req, ct) => api.ReadRangeAsync(req, ct));

    /// <inheritdoc />
    public override Task<DataRangeDeleteResult> DeleteRange(DataRangeDeleteRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (api, req, ct) => api.DeleteRangeAsync(req, ct));

    /// <inheritdoc />
    public override Task<DataSetManyResponse> SetMany(DataSetManyRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (api, req, ct) =>
        {
            await api.SetManyAsync(req.TreeId, req.Upserts, ct).ConfigureAwait(false);
            return new DataSetManyResponse();
        });

    /// <inheritdoc />
    public override Task<CrdtWriteResponse> CrdtWrite(CrdtWriteRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static async (api, req, ct) =>
        {
            await DispatchCrdtWriteAsync(api, req, ct).ConfigureAwait(false);
            return new CrdtWriteResponse();
        });

    /// <inheritdoc />
    public override Task<CrdtReadResponse> CrdtRead(CrdtReadRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (api, req, ct) => DispatchCrdtReadAsync(api, req, ct));

    /// <inheritdoc />
    public override Task<LatticeDataCapabilities> ProbeCapabilities(DataProbeRequest request, ServerCallContext context)
        => InvokeAsync(request, context, static (api, req, ct) => api.ProbeCapabilitiesAsync(req.TreeId, req.Key, ct));

    /// <inheritdoc />
    /// <remarks>
    /// Each frame is written through <see cref="ILatticeDataApi.SetManyStreamAsync"/> as one
    /// batch, so per-key authorization, schema enforcement and the per-entry refusals are
    /// exactly the facade's; the frames are processed one at a time and each is answered
    /// before the next is read, so the server holds one batch per stream. A fault that is
    /// not a per-entry refusal ends the call with the same status the unary RPCs map it to.
    /// </remarks>
    public override Task StreamSetMany(
        IAsyncStreamReader<DataSetManyStreamRequest> requestStream,
        IServerStreamWriter<DataSetManyStreamResponse> responseStream,
        ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(requestStream);
        ArgumentNullException.ThrowIfNull(responseStream);
        return InvokeAsync(
            (Requests: requestStream, Responses: responseStream),
            context,
            static (api, streams, ct) => StreamSetManyAsync(api, streams.Requests, streams.Responses, ct));
    }

    private static async Task<bool> StreamSetManyAsync(
        ILatticeDataApi api,
        IAsyncStreamReader<DataSetManyStreamRequest> requests,
        IServerStreamWriter<DataSetManyStreamResponse> responses,
        CancellationToken cancellationToken)
    {
        string? treeId = null;
        long batchIndex = 0;
        long ordinal = 0;
        long committed = 0;
        long rejected = 0;
        var outcome = new LastBatch();
        while (await requests.MoveNext(cancellationToken).ConfigureAwait(false))
        {
            var frame = requests.Current ?? throw new ArgumentException("A set-many stream frame is empty.");
            ArgumentException.ThrowIfNullOrEmpty(frame.TreeId);
            treeId ??= frame.TreeId;
            if (!string.Equals(frame.TreeId, treeId, StringComparison.Ordinal))
            {
                throw new ArgumentException("Every frame of a set-many stream must name the tree its first frame named.");
            }

            var upserts = frame.Upserts ?? [];
            if (upserts.Count > DataSetManyStreamOptions.MaxBatchSize)
            {
                throw new ArgumentException(
                    $"A set-many stream frame carries at most {DataSetManyStreamOptions.MaxBatchSize} entries.");
            }

            outcome.Value = null;
            if (upserts.Count > 0)
            {
                await api.SetManyStreamAsync(
                    treeId,
                    Frame(upserts),
                    outcome,
                    new DataSetManyStreamOptions { BatchSize = upserts.Count, FirstOrdinal = ordinal },
                    cancellationToken).ConfigureAwait(false);
            }

            var batch = (outcome.Value ?? new DataSetManyStreamBatch
            {
                TreeId = treeId,
                BatchIndex = batchIndex,
                FirstOrdinal = ordinal,
                EntryCount = 0,
                CommittedCount = 0,
            }) with { BatchIndex = batchIndex };
            batchIndex++;
            ordinal += batch.EntryCount;
            committed += batch.CommittedCount;
            rejected += batch.Rejections.Count;
            await responses.WriteAsync(new DataSetManyStreamResponse { Batch = batch }, cancellationToken).ConfigureAwait(false);
        }

        await responses.WriteAsync(new DataSetManyStreamResponse
        {
            Result = new DataSetManyStreamResult
            {
                TreeId = treeId ?? string.Empty,
                EntryCount = ordinal,
                CommittedCount = committed,
                RejectedCount = rejected,
                BatchCount = batchIndex,
            },
        }, cancellationToken).ConfigureAwait(false);
        return true;
    }

    private static async IAsyncEnumerable<DataEntry> Frame(IReadOnlyList<DataEntry> upserts)
    {
        foreach (var entry in upserts)
        {
            yield return entry;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }

    /// <summary>Keeps the one batch outcome a single-frame write reports, on the reporting thread.</summary>
    private sealed class LastBatch : IProgress<DataSetManyStreamBatch>
    {
        public DataSetManyStreamBatch? Value { get; set; }

        public void Report(DataSetManyStreamBatch value) => Value = value;
    }

    private static Task DispatchCrdtWriteAsync(ILatticeDataApi api, CrdtWriteRequest req, CancellationToken ct)
        => req.Op switch
        {
            CrdtWriteOp.CounterIncrement => api.CounterIncrementAsync(req.TreeId, req.Key, req.ReplicaId, req.Amount, ct),
            CrdtWriteOp.CounterDecrement => api.CounterDecrementAsync(req.TreeId, req.Key, req.ReplicaId, req.Amount, ct),
            CrdtWriteOp.SetAdd => api.SetAddAsync(req.TreeId, req.Key, req.Element, req.ReplicaId, ct),
            CrdtWriteOp.SetRemove => api.SetRemoveAsync(req.TreeId, req.Key, req.Element, ct),
            CrdtWriteOp.OrFlagEnable => api.OrFlagEnableAsync(req.TreeId, req.Key, req.ReplicaId, ct),
            CrdtWriteOp.OrFlagDisable => api.OrFlagDisableAsync(req.TreeId, req.Key, ct),
            CrdtWriteOp.RwFlagEnable => api.RwFlagEnableAsync(req.TreeId, req.Key, req.ReplicaId, ct),
            CrdtWriteOp.RwFlagDisable => api.RwFlagDisableAsync(req.TreeId, req.Key, req.ReplicaId, ct),
            CrdtWriteOp.VersionVectorTick => api.VersionVectorTickAsync(req.TreeId, req.Key, req.ReplicaId, ct),
            CrdtWriteOp.RegisterSet => api.RegisterSetAsync(req.TreeId, req.Key, req.ReplicaId, req.Element, ct),
            CrdtWriteOp.SequenceInsertAt => api.SequenceInsertAtAsync(req.TreeId, req.Key, req.Index, req.ReplicaId, req.Element, ct),
            CrdtWriteOp.SequenceRemoveAt => api.SequenceRemoveAtAsync(req.TreeId, req.Key, req.Index, ct),
            CrdtWriteOp.MapSet => api.MapSetAsync(req.TreeId, req.Key, req.Field, req.ReplicaId, req.Element, ct),
            CrdtWriteOp.MapRemove => api.MapRemoveAsync(req.TreeId, req.Key, req.Field, ct),
            CrdtWriteOp.GCounterIncrement => api.GCounterIncrementAsync(req.TreeId, req.Key, req.ReplicaId, req.Amount, ct),
            CrdtWriteOp.GSetAdd => api.GSetAddAsync(req.TreeId, req.Key, req.Element, ct),
            CrdtWriteOp.RwSetAdd => api.RwSetAddAsync(req.TreeId, req.Key, req.Element, req.ReplicaId, ct),
            CrdtWriteOp.RwSetRemove => api.RwSetRemoveAsync(req.TreeId, req.Key, req.Element, req.ReplicaId, ct),
            CrdtWriteOp.MaxRegisterSet => api.MaxRegisterSetAsync(req.TreeId, req.Key, req.Element, ct),
            CrdtWriteOp.MinRegisterSet => api.MinRegisterSetAsync(req.TreeId, req.Key, req.Element, ct),
            _ => throw new ArgumentException($"Unknown CRDT write op '{req.Op}'.", nameof(req)),
        };

    private static async Task<CrdtReadResponse> DispatchCrdtReadAsync(ILatticeDataApi api, CrdtReadRequest req, CancellationToken ct)
    {
        switch (req.Kind)
        {
            case CrdtKind.PnCounter:
                return new CrdtReadResponse { CounterValue = await api.CounterGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false) };
            case CrdtKind.GCounter:
                return new CrdtReadResponse { CounterValue = await api.GCounterGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false) };
            case CrdtKind.OrSet:
                return new CrdtReadResponse { Elements = ToList(await api.SetGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false)) };
            case CrdtKind.GSet:
                return new CrdtReadResponse { Elements = ToList(await api.GSetGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false)) };
            case CrdtKind.RwSet:
                return new CrdtReadResponse { Elements = ToList(await api.RwSetGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false)) };
            case CrdtKind.OrFlag:
                return new CrdtReadResponse { FlagValue = await api.OrFlagGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false) };
            case CrdtKind.RwFlag:
                return new CrdtReadResponse { FlagValue = await api.RwFlagGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false) };
            case CrdtKind.MvRegister:
                return new CrdtReadResponse { Elements = ToList(await api.RegisterGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false)) };
            case CrdtKind.MaxRegister:
                return new CrdtReadResponse { Elements = ToSingletonOrEmpty(await api.MaxRegisterGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false)) };
            case CrdtKind.MinRegister:
                return new CrdtReadResponse { Elements = ToSingletonOrEmpty(await api.MinRegisterGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false)) };
            case CrdtKind.Sequence:
                return new CrdtReadResponse { Elements = ToList(await api.SequenceGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false)) };
            case CrdtKind.VersionVector:
            {
                var vector = await api.VersionVectorGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false);
                var entries = new List<CrdtVectorEntry>(vector.Count);
                foreach (var (replicaId, clock) in vector)
                {
                    entries.Add(new CrdtVectorEntry { ReplicaId = replicaId, Clock = clock });
                }

                return new CrdtReadResponse { Vector = entries };
            }

            case CrdtKind.OrMap:
            {
                var map = await api.MapGetAsync(req.TreeId, req.Key, ct).ConfigureAwait(false);
                var fields = new List<CrdtMapField>(map.Count);
                foreach (var (field, values) in map)
                {
                    fields.Add(new CrdtMapField { Field = field, Values = ToList(values) });
                }

                return new CrdtReadResponse { Map = fields };
            }

            default:
                throw new ArgumentException($"Unknown CRDT read kind '{req.Kind}'.", nameof(req));
        }
    }

    private static List<byte[]> ToList(IReadOnlyList<byte[]> values)
        => values as List<byte[]> ?? [.. values];

    private static List<byte[]> ToSingletonOrEmpty(byte[]? value)
        => value is null ? [] : [value];

    private async Task<TResponse> InvokeAsync<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        Func<ILatticeDataApi, TRequest, CancellationToken, Task<TResponse>> handler)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        using var credentialScope = StampCallerCredential(context);
        using var activeTenantScope = StampActiveTenant(context);

        try
        {
            return await handler(_dataApi, request, context.CancellationToken).ConfigureAwait(false);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (LatticeAuthorizationDeniedException ex)
        {
            // A gate denial is expected control flow on a write-capable surface.
            // Map to PermissionDenied carrying only the non-sensitive tree /
            // operation / subject / reason fields as trailers - never a value.
            throw ToPermissionDenied(ex);
        }
        catch (LatticeTenantAccessDeniedException ex)
        {
            // The caller's active tenant was refused: no valid active tenant could
            // be attributed to the caller (fail-closed resolution), or the caller
            // may not act as the tenant it asserted, or the tenant may not cross
            // into the target tree. This is an authorization outcome, not a
            // capacity one - a per-tenant quota breach is a different type and is
            // mapped to ResourceExhausted below. Expected control flow on a
            // tenant-governed surface, not a server fault: map to PermissionDenied
            // carrying the self-contained caller-facing message.
            throw new RpcException(new Status(StatusCode.PermissionDenied, ex.Message));
        }
        catch (OperationCanceledException)
        {
            throw new RpcException(new Status(StatusCode.Cancelled, "The data-API request was cancelled."));
        }
        catch (Exception ex) when (ex is ILatticeValueValidationFault)
        {
            var validation = (ILatticeValueValidationFault)ex;
            var reason = SafeValidationField(validation.Reason);
            throw new RpcException(
                new Status(StatusCode.InvalidArgument,
                    $"The value was rejected by the tree's schema policy. {reason} Correct the value or update the policy before retrying."),
                new global::Grpc.Core.Metadata
                {
                    { "lattice-validation-code", SafeValidationField(validation.Code) },
                    { "lattice-validation-tree", SafeValidationField(validation.TreeId) },
                    { "lattice-validation-key", SafeValidationField(validation.Key) },
                    { "lattice-validation-reason", reason },
                });
        }
        catch (ArgumentException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (LatticeReservedTreeNamespaceException ex)
        {
            // The call named a tree inside a reserved, internally-composed namespace
            // (_lattice_, sys-, or the structural tenant namespace t/). That id is not
            // addressable through the public surface for any caller, so it is a
            // deterministic caller-side precondition, not a server fault. Map to
            // InvalidArgument carrying the self-contained message, ahead of the generic
            // server-fault catch that would otherwise report a client error as Internal
            // and misdirect the caller to the cluster logs.
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (LatticeCrdtShapeNotRegisteredException ex)
        {
            // A typed OR-Map verb targeted a tree whose host never registered the
            // map shape. This is a deterministic host-configuration precondition,
            // not a server fault: map to FailedPrecondition carrying the
            // self-contained remediation message (register via AddOrMapShape) so
            // the caller is not misdirected to the cluster logs. Placed with the
            // other typed InvalidOperationException-derived arms, ahead of the
            // generic server-fault catch that would otherwise mask it as Internal.
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (LatticeIdempotencyKeyMismatchException ex)
        {
            // Reusing a caller-supplied operationId with a different key (or tree)
            // set is a client-side misuse of the idempotency key, not a server
            // fault. Map to FailedPrecondition carrying the self-contained
            // caller-facing message so no cluster-log spelunking is implied; the
            // guard already fired with nothing partially applied.
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (LatticeReplicationModeMismatchException ex)
        {
            // A CRDT (or plain LWW) write used a shape that differs from the
            // single mode the replicated tree is declared with. This is a
            // deterministic caller/configuration precondition - the write shape
            // is wrong for the tree - not a server fault. Map to FailedPrecondition
            // carrying the self-contained caller-facing message, ahead of the
            // generic server-fault catch that would otherwise mask it as Internal.
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (LatticeSaturatedException ex) when (ex.WriteOutcomeUnknown)
        {
            // A transient storage fault failed a write (#6863). Same retryable code as
            // back-pressure, but the write reached the store and may have landed, so the
            // detail must not claim it was refused.
            throw new RpcException(new Status(
                StatusCode.ResourceExhausted,
                "A transient storage fault failed the write, so its outcome is unknown: it may have been applied. Retry after a short backoff; re-sending the same write is safe for an idempotent write such as a set."));
        }
        catch (LatticeSaturatedException)
        {
            // The tree is WAL-saturated and shed the operation. Map to the
            // canonical "busy, retry later" code so the client can back off.
            throw new RpcException(new Status(
                StatusCode.ResourceExhausted,
                "The requested tree is busy (storage back-pressure) and the operation was refused. Retry after a short backoff."));
        }
        catch (LatticeQuotaExceededException ex)
        {
            // An admission cap was reached: either a per-tree ceiling
            // (LatticeOptions.MaxLiveKeys / MaxEstimatedBytes) or, on a cluster
            // running the tenancy add-on, the active tenant's own quota or
            // sustained request-rate budget. A refusal on a governed surface is a
            // deterministic, caller-facing outcome - the same class of answer as
            // the saturation arm directly above - so it is mapped to the same
            // canonical ResourceExhausted rather than falling through to the
            // generic server-fault arm, which would report a capacity decision as
            // though the server had broken.
            throw ToResourceExhausted(ex);
        }
        catch (LatticeTreeBootstrappingException)
        {
            // The tree's replica is being bootstrapped from a snapshot and its
            // reads are fenced until the import completes (issue #4526). A
            // transient refusal, not a server fault: Unavailable tells the
            // client to back off and retry.
            throw new RpcException(new Status(
                StatusCode.Unavailable,
                "The requested tree is being bootstrapped from a snapshot and its reads are refused until the import completes. Retry after a short backoff."));
        }
        catch (TimeoutException ex)
        {
            // A grain call timed out under load (#5742): the outcome is unknown, so report
            // DeadlineExceeded - never Internal, and never a failure the client may assume.
            _logger.LogWarning(ex, "Api.Data: gRPC call to {Method} timed out inside the cluster; outcome unknown.", context.Method);
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "The request did not complete in time inside the cluster, so its outcome is unknown. Confirm the result before retrying a write."));
        }
        catch (LatticeWalQuiescingException ex)
        {
            // A WAL shard quiesced for a placement move refused the write without committing it
            // (#5800): transient and self-healing, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.Data: gRPC call to {Method} hit a WAL shard quiesced for a placement move.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A storage partition is briefly paused for a placement move and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeWriteFencedException ex)
        {
            // A cross-cluster saga (for example a restore) holds the tree's write fence and
            // refused the write without committing it (#6576). The fence lifts at the saga's
            // decision or its cutover deadline, so the retryable Unavailable, never a server error.
            _logger.LogWarning(ex, "Api.Data: gRPC call to {Method} was refused by a cross-cluster write fence.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is briefly write-fenced by a cross-cluster operation (for example a restore) and the write was not applied. Retry after a short backoff."));
        }
        catch (LatticeTreePurgeSettlingException ex)
        {
            // A purge still holds the tree id and refused the write without committing it
            // (#6576, #5458). The purge tail settles within about a minute, so Unavailable.
            _logger.LogWarning(ex, "Api.Data: gRPC call to {Method} reached a tree whose purge is still settling.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The tree is still being purged and the write was not applied. Retry after about a minute."));
        }
        catch (LatticeShuttingDownException ex)
        {
            // The serving silo is draining for shutdown and refused the operation without
            // committing it (#6576). Unavailable lets the client fail over or retry later.
            _logger.LogWarning(ex, "Api.Data: gRPC call to {Method} reached a silo that is shutting down.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "The serving cluster node is shutting down and the operation was not applied. Retry after a short backoff."));
        }
        catch (OrleansMessageRejectionException ex)
        {
            // A silo was unavailable or rejected the message (#5742): a transient cluster
            // fault, reported as the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.Data: gRPC call to {Method} hit an unavailable cluster node.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node was temporarily unavailable. Retry after a short backoff."));
        }
        catch (EnumerationAbortedException ex)
        {
            // A remote enumerator was lost to a grain deactivation mid-read (#5742): transient,
            // cleared by reading again, so the retryable Unavailable rather than a server error.
            _logger.LogWarning(ex, "Api.Data: gRPC call to {Method} lost a remote enumeration.", context.Method);
            throw new RpcException(new Status(StatusCode.Unavailable, "A cluster node lost the read in progress. Retry after a short backoff."));
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Api.Data: gRPC call to {Method} failed.", context.Method);
            throw new RpcException(new Status(StatusCode.Internal, "The data-API request failed."));
        }
    }

    private static string SafeValidationField(string value)
    {
        var length = Math.Min(value.Length, 1024);
        return string.Create(length, value, static (span, text) =>
        {
            for (var i = 0; i < span.Length; i++)
            {
                var c = text[i];
                span[i] = c is >= ' ' and <= '~' ? c : '?';
            }
        });
    }

    private static RpcException ToPermissionDenied(LatticeAuthorizationDeniedException ex)
    {
        var trailers = new global::Grpc.Core.Metadata
        {
            { DeniedTreeTrailer, ex.TreeId },
            { DeniedOperationTrailer, ex.Operation.ToString() },
            { DeniedSubjectTrailer, ex.SubjectId },
            { DeniedReasonTrailer, ex.Reason },
        };

        return new RpcException(
            new Status(StatusCode.PermissionDenied, ex.Message),
            trailers);
    }

    /// <summary>
    /// Projects an admission refusal onto <see cref="StatusCode.ResourceExhausted"/>,
    /// attaching the breached dimension - and, where the dimension carries one, the
    /// observed value and the configured ceiling - as response trailers so a client
    /// can branch on the outcome without parsing the message. The trailers echo only
    /// fields the self-contained status message already states; never a key and never
    /// a value.
    /// </summary>
    private static RpcException ToResourceExhausted(LatticeQuotaExceededException ex)
    {
        var trailers = new global::Grpc.Core.Metadata
        {
            { QuotaDimensionTrailer, ex.Dimension },
            { QuotaTreeTrailer, ex.TreeId },
        };

        // The transient rate dimension carries no numeric ceiling (both fields are
        // zero), so advertising "current 0 of 0" would be worse than saying nothing.
        if (ex.Limit > 0)
        {
            trailers.Add(QuotaCurrentTrailer, ex.Current.ToString(CultureInfo.InvariantCulture));
            trailers.Add(QuotaLimitTrailer, ex.Limit.ToString(CultureInfo.InvariantCulture));
        }

        // The tenant id is deliberately withheld. On this binding the active tenant
        // is the caller's own assertion (the lattice-active-tenant header), so
        // echoing it back tells the caller nothing it did not send, while on any
        // path where the tenant is derived rather than asserted it would disclose a
        // server-side attribution decision. The dimension is what the caller needs
        // to act on.
        return new RpcException(
            new Status(StatusCode.ResourceExhausted, ex.Message),
            trailers);
    }
}
