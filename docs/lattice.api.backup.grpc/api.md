---
agent_spec: "docs/agents/api/backup.json"
---

# Orleans.Lattice.Api.Backup.Grpc API reference

The public surface is the typed client, the server-side options, the authorization and identity seams, the operation enum and authorization-context struct, the registration extensions, and the wire message records. The gRPC service, method definitions, marshallers, interceptor, and the default header credential bridge / options auth-scheme source are internal and are described by behaviour in [Architecture](architecture.md).

The wire message records are Orleans-serialized (`[GenerateSerializer]`) with stable aliases held in the public `GrpcBackupTypeAliases` constant class.

## Registration

### `LatticeBackupApiGrpcServiceCollectionExtensions`

Static extensions.

- `IServiceCollection AddLatticeBackupApiGrpc(this IServiceCollection services, Action<LatticeBackupApiGrpcOptions>? configure = null)`

  Registers the binding: the method-definition singleton, the server-side service, the default-deny authorizer, the header credential bridge, the options-backed auth-scheme source, and the authorization interceptor. The interceptor is registered globally but scopes enforcement to the backup control-API service by the method each call was routed to (read from the routed endpoint, not the raw request path, which routing matches case-insensitively), so unrelated gRPC services on the same host are unaffected. Call it once: the service registrations are TryAdd-guarded, but every call layers its `configure` delegate and adds the authorization interceptor to the gRPC pipeline again, so after two calls the interceptor runs twice on every RPC. Throws `ArgumentNullException` when `services` is null.

- `IEndpointRouteBuilder MapLatticeBackupApiGrpc(this IEndpointRouteBuilder endpoints)`

  Maps the backup control-API RPC routes. The host must have called `AddLatticeBackupApiGrpc` and must expose the control facade (via `AddLatticeBackupApi`) in the same service provider first. Throws `ArgumentNullException` when `endpoints` is null.

## Client

### `LatticeBackupApiGrpcClient`

The public typed client. Wraps a `CallInvoker` and the code-first method definitions; carries no transport policy of its own.

- `static LatticeBackupApiGrpcClient Create(CallInvoker callInvoker, IServiceProvider serializerProvider)` - builds a client over the invoker, resolving the per-message Orleans serializers from `serializerProvider` (which must have `AddSerializer()` registered). Throws `ArgumentNullException` when either argument is null.

Methods (one per RPC):

| Method | Signature |
|---|---|
| `StartBackupAsync` | `Task<LatticeOperationHandle> StartBackupAsync(LatticeBackupCaptureRequest request, string? operationId = null, CancellationToken cancellationToken = default)` |
| `StartIncrementalBackupAsync` | `Task<LatticeOperationHandle> StartIncrementalBackupAsync(LatticeBackupIncrementalCaptureRequest request, string? operationId = null, CancellationToken cancellationToken = default)` |
| `StartBackupSetAsync` | `Task<LatticeOperationHandle> StartBackupSetAsync(LatticeBackupSetCaptureRequest request, string? operationId = null, CancellationToken cancellationToken = default)` |
| `StartRestoreAsync` | `Task<LatticeOperationHandle> StartRestoreAsync(LatticeRestoreRequest request, string? operationId = null, CancellationToken cancellationToken = default)` |
| `StartColdRestoreAsync` | `Task<LatticeOperationHandle> StartColdRestoreAsync(LatticeRestoreRequest request, string? operationId = null, CancellationToken cancellationToken = default)` |
| `StartBackupHealthCheckAsync` | `Task<LatticeOperationHandle> StartBackupHealthCheckAsync(string backupId, string? operationId = null, CancellationToken cancellationToken = default)` |
| `StartCatalogRebuildAsync` | `Task<LatticeOperationHandle> StartCatalogRebuildAsync(string? operationId = null, CancellationToken cancellationToken = default)` |
| `StartCatalogScrubAsync` | `Task<LatticeOperationHandle> StartCatalogScrubAsync(bool pruneOrphans = false, string? operationId = null, CancellationToken cancellationToken = default)` |
| `GetBackupOperationStatusAsync` | `Task<LatticeOperationStatus?> GetBackupOperationStatusAsync(string operationId, CancellationToken cancellationToken = default)` |
| `ListBackupOperationsAsync` | `Task<LatticeOperationPage> ListBackupOperationsAsync(LatticeOperationListRequest request, CancellationToken cancellationToken = default)` |
| `CancelBackupOperationAsync` | `Task<LatticeOperationStatus?> CancelBackupOperationAsync(string operationId, CancellationToken cancellationToken = default)` |
| `ListBackupsAsync` | `Task<BackupCatalogPage> ListBackupsAsync(BackupCatalogRequest request, CancellationToken cancellationToken = default)` |
| `StreamBackupsAsync` | `IAsyncEnumerable<BackupManifest> StreamBackupsAsync(CancellationToken cancellationToken = default)` |
| `DescribeBackupAsync` | `Task<BackupChainDescription?> DescribeBackupAsync(string backupId, CancellationToken cancellationToken = default)` |
| `DeleteBackupAsync` | `Task<bool> DeleteBackupAsync(string backupId, CancellationToken cancellationToken = default)` |
| `RevertRestoreAsync` | `Task RevertRestoreAsync(LatticeRestoreResult restore, CancellationToken cancellationToken = default)` |
| `ExportArtifactAsync` | `IAsyncEnumerable<ReadOnlyMemory<byte>> ExportArtifactAsync(string backupId, string artifactId, CancellationToken cancellationToken = default)` |
| `GetAuthSchemeAsync` | `Task<AuthSchemeAdvertisement> GetAuthSchemeAsync(AuthSchemeAdvertisementRequest request, CancellationToken cancellationToken = default)` |
| `ProbeCapabilitiesAsync` | `Task<BackupScopeCapabilities> ProbeCapabilitiesAsync(BackupScopeSelector scope, CancellationToken cancellationToken = default)` |
| `ScheduleBackupAsync` | `Task<TimeSpan> ScheduleBackupAsync(BackupScopeSelector scope, bool incremental, TimeSpan interval, CancellationToken cancellationToken = default)` |
| `CancelScheduleAsync` | `Task CancelScheduleAsync(BackupScopeSelector scope, bool incremental, CancellationToken cancellationToken = default)` |
| `GetScopeStatusAsync` | `Task<BackupScopeStatus?> GetScopeStatusAsync(BackupScopeSelector scope, CancellationToken cancellationToken = default)` |
| `IsHealthMonitoringAvailableAsync` | `Task<bool> IsHealthMonitoringAvailableAsync(CancellationToken cancellationToken = default)` |
| `GetBackupHealthAsync` | `Task<BackupHealthReport?> GetBackupHealthAsync(string backupId, CancellationToken cancellationToken = default)` |
| `ConfigureBackupHealthAsync` | `Task ConfigureBackupHealthAsync(string backupId, BackupHealthConfig config, CancellationToken cancellationToken = default)` |
| `GetBackupHealthConfigAsync` | `Task<BackupHealthConfig?> GetBackupHealthConfigAsync(string backupId, CancellationToken cancellationToken = default)` |
| `ScheduleBackupSetAsync` | `Task<BackupSetScheduleStatus> ScheduleBackupSetAsync(LatticeBackupSetScheduleRequest request, CancellationToken cancellationToken = default)` |
| `CancelBackupSetScheduleAsync` | `Task<bool> CancelBackupSetScheduleAsync(string name, CancellationToken cancellationToken = default)` |
| `RemoveBackupSetScheduleAsync` | `Task<bool> RemoveBackupSetScheduleAsync(string name, bool deleteRetainedSets, CancellationToken cancellationToken = default)` |
| `GetBackupSetScheduleStatusAsync` | `Task<BackupSetScheduleStatus?> GetBackupSetScheduleStatusAsync(string name, CancellationToken cancellationToken = default)` |
| `ListBackupSetSchedulesAsync` | `Task<IReadOnlyList<BackupSetScheduleStatus>> ListBackupSetSchedulesAsync(CancellationToken cancellationToken = default)` |
| `RunBackupSetScheduleNowAsync` | `Task<bool> RunBackupSetScheduleNowAsync(string name, CancellationToken cancellationToken = default)` |
| `GetBackupSetScheduleProgressAsync` | `Task<BackupSetScheduleRunProgress?> GetBackupSetScheduleProgressAsync(string name, CancellationToken cancellationToken = default)` |

The `Start*Async` methods send the optional `operationId` as the request message's `TrackingOperationId`, return a `LatticeOperationHandle`, and do not wait for the work to finish. Poll `GetBackupOperationStatusAsync`, page `ListBackupOperationsAsync`, or request cancellation with `CancelBackupOperationAsync`. If the server exposes only `ILatticeBackupControl` and not `ILatticeBackupOperations`, the start, operation-status, list-operations and cancel-operation RPCs return `Unimplemented`, while the direct-call RPCs continue to work.

`ListBackupsAsync`, `RevertRestoreAsync`, `GetAuthSchemeAsync`, `ListBackupOperationsAsync`, and the `StartBackupAsync`, `StartIncrementalBackupAsync`, `StartBackupSetAsync`, `StartRestoreAsync`, and `StartColdRestoreAsync` starts throw `ArgumentNullException` on a null request; `DescribeBackupAsync`, `DeleteBackupAsync`, `ExportArtifactAsync`, `StartBackupHealthCheckAsync`, `GetBackupHealthAsync`, `ConfigureBackupHealthAsync`, and `GetBackupHealthConfigAsync` throw `ArgumentException` on a null or empty id, as do `GetBackupOperationStatusAsync` and `CancelBackupOperationAsync` on a null or empty operation id. `DescribeBackupAsync` and `GetScopeStatusAsync` return `null` when the server reports the target absent; `GetBackupHealthAsync` returns `null` when no stored report exists; `GetBackupHealthConfigAsync` returns the backup's stored monitor configuration (or the server's deployment default when none was stored) and `null` when the backup does not exist. `ProbeCapabilitiesAsync`, `ScheduleBackupAsync`, `CancelScheduleAsync`, and `GetScopeStatusAsync` throw `ArgumentNullException` on a null scope. `ScheduleBackupAsync` throws `ArgumentOutOfRangeException` when `interval` is not strictly positive; it registers a recurring backup of the scope, authorized with the same grant as a capture, and returns the effective cadence actually registered (clamped up to the scheduler minimum when smaller). `CancelScheduleAsync` idempotently removes a runtime full or incremental schedule. `ConfigureBackupHealthAsync` also throws `ArgumentNullException` when `config` is null. `GetAuthSchemeAsync` is unauthenticated - callable before any credential is acquired.

The backup-set schedule methods (issue #6067) mirror the facade verbs of the same names. `ScheduleBackupSetAsync` throws `ArgumentNullException` on a null request; the name-keyed methods throw `ArgumentException` on a null or empty name. `CancelBackupSetScheduleAsync` pauses the schedule and keeps its retained sets, returning `false` when no schedule has the name; `RemoveBackupSetScheduleAsync` returns `false` when nothing was removed; `GetBackupSetScheduleStatusAsync` returns `null` for an unknown name; and `RunBackupSetScheduleNowAsync` returns `false` when a run is already in flight and throws `KeyNotFoundException` when the server answers `NotFound` (no schedule has the name). `GetBackupSetScheduleProgressAsync` is the lightweight read for polling a run: it returns only the in-flight run's `BackupSetScheduleRunProgress`, or `null` when no run is in flight, and throws `KeyNotFoundException` when the server answers `Found` `false` (no schedule has the name). When the server's backup control does not implement backup-set schedules the server answers `Unimplemented`, which each of these methods surfaces as `NotSupportedException`; a server that predates `GetBackupSetScheduleProgress` answers `Unimplemented` for it too, so a poller can fall back to `ListBackupSetSchedulesAsync`.

## Server-side options

### `LatticeBackupApiGrpcOptions`

See [Configuration](configuration.md) for the full table. Properties: `bool RequireAuthorization` (default `true`), `string CredentialHeaderName` (default `authorization`), `string CredentialScheme` (default `Bearer`), `string ActiveTenantHeaderName` (default `lattice-active-tenant`), and `IList<AuthSchemeDescriptor> AdvertisedAuthSchemes` (empty by default).

## Authorization and identity seams

### `ILatticeBackupApiAuthorizer`

The transport meta-authorization seam. A host supplies an implementation to decide whether an inbound call may drive the backup control API.

- `Task<bool> IsAuthorizedAsync(LatticeBackupApiAuthorizationContext authorizationContext, CancellationToken cancellationToken)` - `true` to allow, `false` to reject with `PermissionDenied`.

### `DenyAllBackupApiAuthorizer` : `ILatticeBackupApiAuthorizer`

The default authorizer, registered automatically, that rejects every protected call so a host that maps the surface without configuring authorization fails closed. The unauthenticated `GetAuthScheme` discovery RPC bypasses this authorizer.

### `AllowAllBackupApiAuthorizer` : `ILatticeBackupApiAuthorizer`

An opt-in authorizer that permits every protected call, for trusted-network deployments behind a separate authentication boundary. Register explicitly to override the default-deny posture.

### `ILatticeBackupApiCredentialBridge`

The identity seam that lifts the caller identity on an inbound gRPC call into an ambient `LatticeCredential` so the backup access gate can resolve the caller's subject.

- `LatticeCredential? Resolve(ServerCallContext context)` - the resolved credential, or `null` when the call carries none (the caller is then anonymous, and denied when auth-backed backup control is active). The built-in default reads a single configurable bearer-style header; a host registers its own implementation for a bespoke identity source (client certificate, signed edge header, pre-resolved principal).

### `ILatticeBackupApiAuthSchemeSource`

Supplies the advertisement the unauthenticated `GetAuthScheme` RPC returns.

- `AuthSchemeAdvertisement GetAdvertisement()` - the current advertisement (an empty one when nothing is configured). An implementation must return only public configuration - never a secret.

### `LatticeBackupApiOperation`

Identifies which control-API operation an inbound call invokes, so an authorizer can make per-operation decisions. The values carry no explicit numbers and are declared in this order: the direct-call values `ListBackups`, `StreamBackups`, `DescribeBackup`, `DeleteBackup`, `RevertRestore`, `ExportArtifact`, `ScheduleBackup`, `CancelSchedule`, `GetScopeStatus`, `IsHealthMonitoringAvailable`, `GetBackupHealth`, and `ConfigureBackupHealth`; then `Unknown`; then the accept-then-poll values `StartBackup`, `StartIncrementalBackup`, `StartBackupSet`, `StartRestore`, `StartColdRestore`, `GetBackupOperationStatus`, `ListBackupOperations`, `CancelBackupOperation`, `StartBackupHealthCheck`, `StartCatalogRebuild`, and `StartCatalogScrub`; then `GetBackupHealthConfig`, which reads what `ConfigureBackupHealth` writes, so a policy that admits that write should admit it too; then the backup-set schedule values `ScheduleBackupSet`, `CancelBackupSetSchedule`, `RemoveBackupSetSchedule`, `GetBackupSetScheduleStatus`, `ListBackupSetSchedules`, and `RunBackupSetScheduleNow`; then `GetBackupSetScheduleProgress`, which reads a subset of what `GetBackupSetScheduleStatus` returns, so a policy that admits that read should admit it too. The values of the removed blocking RPCs (`CreateBackup`, `CreateIncrementalBackup`, `CreateBackupSet`, `RestoreBackup`, and `CheckBackupHealth`) were deleted in this major version, so the numeric value of every remaining member changed: an authorizer should compare against the named members, never persisted integers. The `ProbeCapabilities` RPC has no dedicated value: the interceptor presents it to the authorizer as `Unknown`, so a policy that refuses `Unknown` also refuses capability probes. The unauthenticated `GetAuthScheme` RPC never reaches the authorizer.

### `LatticeBackupApiAuthorizationContext`

A `readonly struct` describing an inbound call to the authorizer.

- Constructor: `LatticeBackupApiAuthorizationContext(ServerCallContext call, LatticeBackupApiOperation operation, string? targetId)`. Throws `ArgumentNullException` when `call` is null.
- `ServerCallContext Call` - the underlying gRPC call context (headers, deadline, peer).
- `LatticeBackupApiOperation Operation` - the operation being invoked.
- `string? TargetId` - the backup id for a call keyed by one (describe, delete, a restore or cold-restore start, revert, export, the health-check start, and the health read and configure calls); the scope tree id for a single-scope capture or incremental start, a schedule, a cancel-schedule, or a scope-status read; `null` for the whole-catalog listing and drain, a backup-set capture start, a catalog rebuild or scrub start, an operation status, list, or cancel, a capability probe, the health-monitoring availability flag, and every backup-set schedule call (a set schedule spans many trees, and the facade authorizes each member tree itself).

## Wire message records

Each RPC wraps the facade DTOs in one of these Orleans-serialized request / response records. Properties marked `required` must be set by the caller.

| Record | Members |
|---|---|
| `BackupCaptureRequestMessage` | `required string Name`, `required BackupScopeSelector Scope`, `int PageSize` (default `LatticeBackupCaptureRequest.DefaultPageSize`), `string? TrackingOperationId` (start RPC idempotency id). |
| `BackupIncrementalCaptureRequestMessage` | `required string Name`, `required BackupScopeSelector Scope`, `required string BaseBackupId`, `int PageSize` (default as above), `string? TrackingOperationId`. |
| `BackupSetCaptureRequestMessage` | `required string Name`, `required IReadOnlyList<BackupScopeSelector> Scopes`, `bool CrossTreeConsistent`, `int PageSize` (default `LatticeBackupCaptureRequest.DefaultPageSize`), `string? TrackingOperationId`. |
| `BackupCaptureResponse` | `required string BackupId`, `required BackupManifest Manifest`. Returned by no RPC since the blocking capture RPCs were removed; kept as a public wire type. |
| `BackupSetCaptureResponse` | `required BackupSetManifest SetManifest`, `required IReadOnlyList<BackupCaptureResponse> Members` (one per captured tree). `SetManifest.SetId` is `string?` and is `null` for a single-scope capture, which stamps no set membership; it is non-null only for a set spanning two or more trees, where it matches the `SetId` on every member's catalog row. Returned by no RPC since the blocking backup-set RPC was removed; kept as a public wire type. |
| `BackupDescribeRequest` | `required string BackupId`. |
| `BackupChainResponse` | `bool Found`, `BackupManifest? Manifest`, `IReadOnlyList<string> ChainBackupIds`. |
| `BackupDeleteRequest` | `required string BackupId`. |
| `BackupDeleteResponse` | `bool Deleted`. |
| `BackupStreamRequest` | (empty - drains the whole readable catalog). |
| `RestoreRequestMessage` | `required string BackupId`, `string? TargetTreeId`, `BackupScopeSelector? Scope`, `LatticeRestoreMode Mode` (default `InPlace`), `string? OperationId` (restore engine idempotency key), `int ApplyBatchSize` (default `LatticeRestoreRequest.DefaultApplyBatchSize`), `string? TrackingOperationId` (start RPC idempotency id). |
| `RestoreResponse` | `required string BackupId`, `required string TargetTreeId`, `LatticeRestoreMode Mode`, `required string OperationId`, `IReadOnlyList<string> ManifestChain`, `long EntriesApplied`, `string? ShadowPhysicalTreeId`, `string? PreviousPhysicalTreeId`, `long KeysWithMissingChanges` (a server of v10.6.0 or earlier does not report it: zero from there does not mean that none is missing). |
| `RevertRestoreResponse` | (empty). |
| `ArtifactExportRequest` | `required string BackupId`, `required string ArtifactId`. |
| `ArtifactChunk` | `required byte[] Data` - one chunk of a streamed artifact. |
| `AuthSchemeAdvertisementRequest` | (empty). |
| `AuthSchemeAdvertisement` | `IReadOnlyList<AuthSchemeDescriptor> Schemes`. |
| `AuthSchemeDescriptor` | `required string SchemeId`, `string DisplayName`, `IReadOnlyDictionary<string, string> Parameters`. |
| `BackupCapabilityProbeRequest` | `required BackupScopeSelector Scope` - the scope the read-only capability probe reports on. |
| `BackupScheduleRequestMessage` | `required BackupScopeSelector Scope`, `bool Incremental`, `long IntervalTicks` - the requested cadence between captures, sent as `TimeSpan.Ticks`. |
| `BackupScheduleResponse` | `bool Scheduled`, `long EffectiveIntervalTicks` - the cadence actually registered (clamped up to the scheduler minimum), as `TimeSpan.Ticks`. |
| `BackupCancelScheduleRequestMessage` | `required BackupScopeSelector Scope`, `bool Incremental` - the runtime schedule to remove. |
| `BackupCancelScheduleResponse` | (empty). |
| `BackupScopeStatusRequestMessage` | `required BackupScopeSelector Scope` - the scope whose status should be described. |
| `BackupScopeStatusResponse` | `bool Found`, `BackupScopeSelector? Scope`, `bool FullScheduleRegistered`, `bool IncrementalScheduleRegistered`, `DateTimeOffset? LastFullRunUtc`, `DateTimeOffset? LastFullSuccessUtc`, `DateTimeOffset? LastIncrementalRunUtc`, `DateTimeOffset? LastIncrementalSuccessUtc`, `BackupScopeRunOutcome LastRunOutcome`, `int ChainDepth`, `long? RuntimeFullBackupIntervalTicks`, `long? RuntimeIncrementalBackupIntervalTicks`. |
| `BackupHealthAvailabilityRequest` | (empty). |
| `BackupHealthAvailabilityResponse` | `bool Available`. |
| `BackupHealthCheckRequestMessage` | `required string BackupId`, `string? TrackingOperationId` (the `StartBackupHealthCheck` idempotency id). |
| `BackupHealthGetRequestMessage` | `required string BackupId`. |
| `BackupHealthReportResponse` | `bool Found`, `BackupHealthReport? Report`. |
| `BackupHealthConfigureRequestMessage` | `required string BackupId`, `bool MonitoringEnabled`, `long IntervalTicks`. |
| `BackupHealthConfigureResponse` | (empty). |
| `BackupHealthConfigGetRequestMessage` | `required string BackupId` - the backup whose stored monitor settings `GetBackupHealthConfig` reads. |
| `BackupHealthConfigResponse` | `bool Found`, `BackupHealthConfig? Config` - the backup's effective monitor settings: the stored override, or the deployment default when none was stored. An unknown backup has `Found` `false` and a null `Config`. |
| `BackupOperationRequestMessage` | `required string OperationId` - used by `GetBackupOperationStatus` and `CancelBackupOperation`. |
| `BackupOperationStatusResponse` | `LatticeOperationStatus? Status` - absent when the operation is unknown or not visible. |
| `BackupCatalogRebuildRequestMessage` | `string? TrackingOperationId` - the `StartCatalogRebuild` idempotency id. |
| `BackupCatalogScrubRequestMessage` | `bool PruneOrphans`, `string? TrackingOperationId` - the `StartCatalogScrub` request. |
| `BackupSetScheduleRequestMessage` | `required LatticeBackupSetScheduleRequest Request` - the `ScheduleBackupSet` request, carried as the serializable facade record. |
| `BackupSetScheduleStatusResponse` | `bool Found`, `BackupSetScheduleStatus? Status` - returned by `ScheduleBackupSet` and `GetBackupSetScheduleStatus`; an unknown schedule has `Found` `false` and a null `Status`. |
| `BackupSetScheduleNameRequestMessage` | `required string Name` - used by `CancelBackupSetSchedule`, `GetBackupSetScheduleStatus`, `RunBackupSetScheduleNow`, and `GetBackupSetScheduleProgress`. |
| `BackupSetScheduleRemoveRequestMessage` | `required string Name`, `bool DeleteRetainedSets` - the `RemoveBackupSetSchedule` request. |
| `BackupSetScheduleActionResponse` | `bool Result` - the facade's answer for `CancelBackupSetSchedule`, `RemoveBackupSetSchedule`, and `RunBackupSetScheduleNow`. |
| `BackupSetScheduleListRequestMessage` | (empty). |
| `BackupSetScheduleListResponse` | `IReadOnlyList<BackupSetScheduleStatus> Schedules` - the caller's readable schedules, in name order. |
| `BackupSetScheduleProgressResponse` | `bool Found`, `BackupSetScheduleRunProgress? Progress` - returned by `GetBackupSetScheduleProgress`; an unknown schedule has `Found` `false`, and a schedule with no run in flight has `Found` `true` and a null `Progress`. |

The start RPCs return `LatticeOperationHandle`, `GetBackupOperationStatus` and `CancelBackupOperation` return `BackupOperationStatusResponse`, and `ListBackupOperations` returns `LatticeOperationPage`. The `RevertRestore` RPC reuses `RestoreResponse` as its request shape (the client sends back the restore result to revert) and returns `RevertRestoreResponse`. The `ProbeCapabilities` RPC takes a `BackupCapabilityProbeRequest` and returns a `BackupScopeCapabilities` (defined in [`Orleans.Lattice.Api.Backup`](../lattice.api.backup/api.md)). The schedule RPCs use `BackupScheduleRequestMessage` / `BackupScheduleResponse` and `BackupCancelScheduleRequestMessage` / `BackupCancelScheduleResponse`. The health RPCs use the `BackupHealth*` records above and facade DTOs from `Orleans.Lattice.Backup`. The `ListBackups` RPC takes the facade's `BackupCatalogRequest` and returns its `BackupCatalogPage` directly, and `StreamBackups` takes a `BackupStreamRequest` and streams `BackupManifest` messages. `RestoreResponse` carries no tenant dead-letter counters, so the `LatticeRestoreResult` the server rebuilds from a `RevertRestore` request reports `DeadLetteredCrossTenant` and `DeadLetteredOverQuota` as `0` (a revert does not read them). A tracked restore or cold restore keeps both counters in its result map, so `BackupOperationResults.TryReadRestoreResult` over a status read through gRPC restores them.

## Serialization aliases

### `GrpcBackupTypeAliases`

A public static class holding the stable Orleans serialization alias constants for the wire message records, referenced by their `[Alias(...)]` attributes so the wire contract stays stable across renames. `AliasPrefix` is `oibg.`, and there is one constant per wire message record, named after the record (for example `BackupCaptureRequestMessage` is `oibg.capreq`, `BackupHealthConfigureResponse` is `oibg.hcfgresp`, `BackupOperationRequestMessage` is `oibg.opreq`, and `BackupOperationStatusResponse` is `oibg.opstat`).
