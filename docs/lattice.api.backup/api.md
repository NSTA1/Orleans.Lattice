---
agent_spec: "docs/agents/api/backup.json"
---

# Orleans.Lattice.Api.Backup API reference

This package's own public surface is the registration extension and the options type. The control facade interfaces (`ILatticeBackupControl` and `ILatticeBackupOperations`), the model records they return and accept, and their `ApiBackupTypeAliases` constant class are published in the shared `Orleans.Lattice.Api.Abstractions` package under the same `Orleans.Lattice.Api.Backup` namespace; this package implements both interfaces and registers them on one singleton. The facade interfaces are the contracts the gRPC binding adapts over, and are described by their operations below, in [Backup operations](operations.md), and in [Architecture](architecture.md).

The model records are Orleans-serialized (`[GenerateSerializer]`, `[Immutable]`) with stable aliases held in the public `ApiBackupTypeAliases` constant class.

## Registration

### `LatticeApiBackupServiceCollectionExtensions`

Static extension method on `ISiloBuilder`.

- `ISiloBuilder AddLatticeBackupApi(this ISiloBuilder builder, Action<LatticeApiBackupOptions>? configure = null)`

  Adds the transport-agnostic backup / restore control facade: binds `LatticeApiBackupOptions`, registers the singleton every transport binding adapts over as both `ILatticeBackupControl` and `ILatticeBackupOperations`, and an idempotency marker. Adds no transport behaviour of its own. Must be called after `AddLatticeBackup(...)`; throws `InvalidOperationException` when called first. Throws `ArgumentNullException` when `builder` is null. Idempotent.

## Options

### `LatticeApiBackupOptions`

The read-bounding knobs the control facade honours for its paged catalog listing. See [Configuration](configuration.md) for defaults.

- `int DefaultListPageSize` - page size used when a listing request leaves its page size unset.
- `int MaxListPageSize` - the largest listing page size honoured; larger requests are clamped down.

## Facade operations

Every tree name these operations accept is a **tenant-local name**: the facade resolves it to its effective, tenant-scoped id through `ITenantContextResolver.ResolveEffectiveTreeIdAsync` at the entry point and uses that one id for **both** the authorization check and the operation, so a verb can never authorize one tree and act on another. This covers a `BackupScopeSelector`'s tree, a catalog listing's `TreeId` filter, a restore's or cold restore's `TargetTreeId`, and the `TargetTreeId` of a `LatticeRestoreResult` handed back to revert. A `BackupId` is **not** composed - it is already a recorded, effective id, so scoping it again would double-scope it or re-attribute another tenant's backup to the caller. With the tenancy add-on absent - or registered, but with no active tenant asserted, which resolves the default tenant - the bare name is returned unchanged, so behaviour is byte-for-byte as before. Under an asserted non-default tenant an unqualified name is scoped into that tenant's `t/{tenant}/{name}` namespace, and an already-qualified `t/` id or a `_lattice_` system-tree name passes through unchanged (a well-formed foreign `t/{other}/{name}` is left to the tenancy access gate, which refuses it unless the owning tenant has issued a matching cross-tenant grant). The call fails closed with a `LatticeTenantAccessDeniedException` when the asserted tenant fails validation against the caller's own membership (an anonymous caller can never act as a tenant), or - outside a system-origin scope - when it names a `sys-` tree or a malformed `t/` id that belongs to no tenant. See [`Orleans.Lattice.Tenancy`](../lattice.tenancy/README.md).

The facade exposes the direct-call `ILatticeBackupControl` surface and the accept-then-poll `ILatticeBackupOperations` surface on the same singleton. The [gRPC binding](../lattice.api.backup.grpc/api.md) projects the remote-safe subset as RPCs; inventory is in-process-only, while the tracked catalog rebuild and scrub operations are served over the wire. Operations that touch backup data authorize their scope fail-closed before touching data; advisory capability and availability probes report state without mutating data.

| Operation | Shape | Returns |
|---|---|---|
| Start backup (`ILatticeBackupOperations.StartBackupAsync`) | takes a `LatticeBackupCaptureRequest` and optional operation id | `LatticeOperationHandle` |
| Start incremental backup (`StartIncrementalBackupAsync`) | takes a `LatticeBackupIncrementalCaptureRequest` and optional operation id | `LatticeOperationHandle` |
| Start backup set (`StartBackupSetAsync`) | takes a `LatticeBackupSetCaptureRequest` and optional operation id | `LatticeOperationHandle` |
| Start restore (`StartRestoreAsync`) | takes a `LatticeRestoreRequest` and optional operation id | `LatticeOperationHandle` |
| Start cold restore (`StartColdRestoreAsync`) | takes a `LatticeRestoreRequest` and optional operation id | `LatticeOperationHandle` |
| Start backup health check (`StartBackupHealthCheckAsync`) | takes a backup id and optional operation id | `LatticeOperationHandle` |
| Start catalog rebuild (`StartCatalogRebuildAsync`) | takes an optional operation id | `LatticeOperationHandle` |
| Start catalog scrub (`StartCatalogScrubAsync`) | takes a `bool pruneOrphans` and optional operation id | `LatticeOperationHandle` |
| Get operation status (`GetOperationStatusAsync`) | takes an operation id | `LatticeOperationStatus?` |
| List operations (`ListOperationsAsync`) | takes a `LatticeOperationListRequest` | `LatticeOperationPage` |
| Cancel operation (`CancelOperationAsync`) | takes an operation id | `LatticeOperationStatus?` |
| List backups (`ListBackupsAsync`) | takes a `BackupCatalogRequest` | `BackupCatalogPage` |
| Stream backups (`StreamBackupsAsync`) | streams | `IAsyncEnumerable<BackupManifest>` in backup-id order |
| Describe backup (`DescribeBackupAsync`) | takes a backup id | `BackupChainDescription?` (null when absent) |
| Delete backup (`DeleteBackupAsync`) | takes a backup id | `bool` (true when one was deleted) |
| Revert restore (`RevertRestoreAsync`) | takes a `LatticeRestoreResult` | (void) |
| Export artifact (`ExportArtifactAsync`) | takes a backup id and artifact id | `IAsyncEnumerable<ReadOnlyMemory<byte>>` |
| Get inventory (`GetInventoryAsync`) | (none) | `BackupInventoryReport` |
| Is health monitoring available (`IsHealthMonitoringAvailableAsync`) | (none) | `bool` (true when the sink is durable) |
| Get backup health (`GetBackupHealthAsync`) | takes a backup id | `BackupHealthReport?` (last stored, null when none/absent) |
| Configure backup health (`ConfigureBackupHealthAsync`) | takes a backup id and a `BackupHealthConfig` | (void) |
| Get backup health config (`GetBackupHealthConfigAsync`) | takes a backup id | `BackupHealthConfig?` (the stored override, else the deployment default; null when the backup is absent) |
| Get scope status (`GetScopeStatusAsync`) | takes a `BackupScopeSelector` | `BackupScopeStatus?` (null when unknown) |
| Probe capabilities (`ProbeCapabilitiesAsync`) | takes a `BackupScopeSelector` | `BackupScopeCapabilities` |
| Schedule backup (`ScheduleBackupAsync`) | takes a `LatticeBackupScheduleRequest` | (void) |
| Cancel schedule (`CancelScheduleAsync`) | takes a `BackupScopeSelector` and `bool incremental` | (void) |
| Schedule backup set (`ScheduleBackupSetAsync`) | takes a `LatticeBackupSetScheduleRequest` | `BackupSetScheduleStatus` |
| Cancel backup-set schedule (`CancelBackupSetScheduleAsync`) | takes a schedule name | `bool` (true when the schedule exists) |
| Remove backup-set schedule (`RemoveBackupSetScheduleAsync`) | takes a schedule name and `bool deleteRetainedSets` | `bool` (true when one was removed) |
| Get backup-set schedule status (`GetBackupSetScheduleStatusAsync`) | takes a schedule name | `BackupSetScheduleStatus?` (null when absent) |
| List backup-set schedules (`ListBackupSetSchedulesAsync`) | (none) | `IReadOnlyList<BackupSetScheduleStatus>` (the caller's tenant, name order) |
| Run backup-set schedule now (`RunBackupSetScheduleNowAsync`) | takes a schedule name | `bool` (false when a run was already in flight) |
| Get backup-set schedule progress (`GetBackupSetScheduleProgressAsync`) | takes a schedule name | `BackupSetScheduleRunProgress?` (null when no run is in flight; throws `KeyNotFoundException` when no schedule has the name) - the lightweight read for polling a run |

Long-running backup and restore flows start through `ILatticeBackupOperations`, then report progress and outcomes through `GetOperationStatusAsync` / `ListOperationsAsync`. The blocking `LATTICE0002` verbs were removed in this major version; see [Backup operations](operations.md#migrating-from-the-removed-blocking-verbs) for the migration table and result-map guidance.

Start backup set captures one full backup per distinct tree scope under a single set manifest, so an operator can back up several trees as one unit; it authorizes every member scope fail-closed before any capture, so a set that names one forbidden scope is rejected whole. When cross-tree consistency is requested the members share one consistency fence. The returned `BackupSetManifest.SetId` is the value each member's `BackupCatalogIndexRow.SetId` carries, so a consumer can group the `ListBackupsAsync` rows of one set by it; a **single-scope** capture stamps no membership and so reports `SetId` as `null`, matching the `null` its catalog row reports. The `LatticeBackupSetCaptureRequest` / `LatticeBackupSetCaptureResult` and `BackupSetManifest` types are defined in [`Orleans.Lattice.Backup`](../lattice.backup/api.md).

Schedule backup registers (or updates) a recurring backup of one scope: the scheduler grain persists the scope and registers an Orleans reminder that fires every interval, capturing a full or an incremental backup per the request. It authorizes the scope with the same grant as a capture, and clamps a sub-minimum interval up to the scheduler minimum. A runtime schedule registered this way overrides the startup-configured cadence for the chosen kind. Cancel schedule removes that runtime full or incremental schedule for the scope and is idempotent. The `LatticeBackupScheduleRequest` type is defined in [`Orleans.Lattice.Backup`](../lattice.backup/api.md).

Schedule backup set registers (or updates) a named schedule that captures one backup set per interval (issue #6067) - over named scopes, or over every user tree in the caller's tenant, either re-resolved at every run so trees created later are included or pinned at registration - and returns its `BackupSetScheduleStatus`. Use it, rather than per-tree schedules, when trees are written together and must restore to one coherent point: each run is a cross-tree-consistent set by default, every retained set restores whole with `RestoreTreeSetAsync(setId)` (`ScheduledBackupSet.SetId`) and can be reverted per member, and retention keeps and prunes whole sets. The schedule name is tenant local and composed under the caller's tenant like a tree name. The caller must hold the Backup grant over every tree the set captures; a schedule over all trees that also captures trees created later requires the Backup grant over the tenant-wide scope (`t/{tenant}/*`), or for the default tenant the cluster-wide scope (`*`), because a reminder-driven run has no caller to authorize a new tree against. Re-registering with an unchanged interval keeps the timing of the next run. The other set-schedule verbs authorize the same way against the schedule's recorded trees: cancel pauses the schedule (its retained sets stay restorable and held from per-tree retention), remove forgets it and lifts its holds - optionally deleting the retained sets' backups that no other schedule or capture needs - get and list read status (list omits schedules the caller may not read), get progress reads only an in-flight run's progress (the lightweight read for polling a run, `null` once it has finished), and run now starts one run immediately, joining a run already in flight rather than stacking a second. A caller without the grant cannot tell which schedule names exist (issue #6292): every named verb, and the replace path of schedule, gives such a caller the same `LatticeAuthorizationDeniedException` whether or not a schedule has the name, and the new request is authorized before the schedule it would replace. An absent name reads as absent (`null`, `false`, or `KeyNotFoundException`) only to a caller holding the tenant-wide (or cluster-wide) Backup grant, which already covers - and can list - every schedule in the tenant. Every verb has a default interface implementation that throws `NotSupportedException`, so an implementation that predates them keeps compiling. See [Scheduled backup sets](../lattice.backup/architecture.md#scheduled-backup-sets).

Start restore authorizes the Restore grant over its target scope before it accepts the operation. The target tree is the request's `TargetTreeId` (composed under the active tenant) or, when the request names none, the tree the catalogued manifest was captured from, and the request's sub-scope kind and key or prefix are kept on it. A prefix sub-scope needs range authority covering every key under that prefix; a grant on the prefix string alone is not enough, and a deny carve-out below the prefix refuses the restore. The check is never skipped: when neither resolves - no target tree and a backup id the catalog does not hold - the Restore grant over the reserved `sys-backup-catalog` tree is required instead, the cluster-wide grant that catalog rebuild and scrub require. The restore engine then resolves the manifest itself (catalog first, then the sink) and authorizes again - including, on a cross-tree retarget, the Backup grant over the tree the backup was captured from - before a replicated target is handed to the coordinated restore path. Revert restore authorizes the Restore grant over the whole target tree. Revert passes the restore engine's own failures through unchanged, and a started restore or cold restore records them as its `FailureReason`, including a shadow-cutover restore or a revert refused while the target tree is deleted, a delete of it is pending, or another alias change holds its alias reservation, and one refused by the registered tree ownership guard; see [`ILatticeBackupRestoreService`](../lattice.backup/api.md#ilatticebackuprestoreservice).

Backup-set restore is exposed by the backup engine restore service and the tree-admin facade (`ILatticeTreeAdmin.RestoreTreeSetAsync`), not by `ILatticeBackupControl` or the backup gRPC binding. A set a backup-set schedule captured resolves to the membership the schedule recorded, so it restores every member even after a later set re-stamped an unchanged member. Its public shape is `Task<IReadOnlyList<LatticeRestoreResult>> RestoreSetAsync(string setId, CancellationToken cancellationToken = default)`: it restores every member tree in the captured set, using shadow-cutover restores for the members and a coordinated all-or-nothing saga when any member is replicated. With no replicated member, the members restore one at a time and a member already restored is not undone if a later one fails. Only a set spanning two or more trees has a set id to pass here; a single-scope capture reports a `null` `SetId` and is restored as an ordinary backup with `RestoreAsync(backupId)`.

The request / result types prefixed `LatticeBackup*` / `LatticeRestore*` and `BackupManifest` / `BackupScopeSelector` are defined in [`Orleans.Lattice.Backup`](../lattice.backup/api.md); the facade's own model records (shipped in `Orleans.Lattice.Api.Abstractions`) are documented below. `BackupManifest` includes `string? CapturingClusterId`, the id of the cluster that authored the capture and owns the WAL cursor lineage; legacy manifests can carry `null`, which readers treat as the local cluster.

Start catalog rebuild re-registers every self-describing manifest the durable sink holds, and whose every referenced artifact is still in the sink, into the reserved `sys-backup-catalog` tree - a manifest an interrupted delete left with some artifacts gone stays unlisted until the delete is retried - so the sink is the single source of truth and the catalog a rebuildable, self-healing projection over it. It is a high-privilege administrative action authorized fail-closed with the Restore (author / bulk-load) grant over the catalog tree, and is idempotent: a manifest already catalogued is reconciled in place (keeping its immutable capture timestamp) rather than duplicated, and a catalog missing rows the sink has is repopulated. Its succeeded operation's result map carries how many manifests were scanned, freshly added, and reconciled, which `BackupOperationResults.TryReadCatalogRebuildReport` turns back into a `BackupCatalogRebuildReport`. The `BackupCatalogRebuildReport` type is defined in [`Orleans.Lattice.Backup`](../lattice.backup/api.md).

Start catalog scrub is the reconcile pass in the other direction: it enumerates every catalog row and probes the durable sink for its resolvability, reporting the orphans - catalog rows whose sink payload (manifest, or a referenced artifact) is gone, so the backup can no longer be resolved or restored. It shares the rebuild op's high-privilege, fail-closed Restore grant over the catalog tree. It is non-destructive by default: it only flags orphans and leaves the catalog untouched. Removal of orphan rows is an explicit opt-in (`pruneOrphans: true`), which deletes each orphan under system origin and is idempotent on re-run (a pruned orphan is no longer scanned). Its succeeded operation's result map carries how many rows were scanned, how many were orphans, how many were removed, whether pruning ran, and the orphan backup ids, which `BackupOperationResults.TryReadCatalogScrubReport` turns back into a `BackupCatalogScrubReport`. The `BackupCatalogScrubReport` type is defined in [`Orleans.Lattice.Backup`](../lattice.backup/api.md).

Start cold restore is the disaster-recovery entry point: it restores a backup into a **fresh** cluster from the durable sink alone, with zero dependency on any surviving `sys-backup-catalog`. It bootstraps the reserved `sys-` trees if they are absent, resolves the target (tip) manifest from the durable sink alone (never the catalog), and hands the request to the HLC-preserving restore engine, whose `BaseBackupId` chain walk and artifact verification read catalog-first with a sink fallback - so on a cluster that lost its catalog the whole chain resolves from the sink; it then re-projects the catalog from the sink so the recovered cluster is left with a correct catalog. It is authorized fail-closed against the target scope's Restore grant - derived from the request's target tree or, when absent, the sink-held manifest; when neither resolves, against the Restore grant over the reserved `sys-backup-catalog` tree instead, so the check is never skipped - and, when it retargets the backup onto a different tree, the restore engine additionally requires the Backup grant over the tree the backup was captured from. It is idempotent. It takes a `LatticeRestoreRequest` and records the `LatticeRestoreResult` keys in its result map (both types defined in [`Orleans.Lattice.Backup`](../lattice.backup/api.md)); the operation fails with `LatticeRestoreValidationException` when the backup is absent from the sink, the base chain is broken, or an artifact is missing or tampered.

The backup-health operations surface the periodic health monitor to an operator. Is health monitoring available reports whether the registered sink is durable (`ILatticeBackupSink.IsDurable`), so a UI can hide the health column when payload lives in the ephemeral in-cluster sink. It reflects the sink alone: `LatticeBackupHealthOptions.Enabled` is not consulted, so it reports `true` against a durable sink even when the periodic monitor is disabled, and on-demand checks still work there. Start backup health check runs an on-demand verification of one backup - resolving its manifest, checking every referenced artifact's presence, and re-hashing each present artifact against its recorded digest - then persists the `BackupHealthReport` and records its verdict in the operation's result map; it authorizes the backup's scope fail-closed and throws `KeyNotFoundException` for an unknown backup id before starting anything. Get backup health returns the last stored report for a backup (or `null` when none has been stored or the backup is absent) under the same read grant. Configure backup health stores a per-backup `BackupHealthConfig` (enable / disable plus interval) overriding the cluster default cadence; it authorizes fail-closed and throws `KeyNotFoundException` for an unknown backup id. The `BackupHealthReport` and `BackupHealthConfig` types are defined in [`Orleans.Lattice.Backup`](../lattice.backup/api.md).

## Model records

### `BackupCatalogRequest`

Paging request for the catalog listing. By default the catalog is enumerated ascending by backup id.

- `int PageSize` - maximum manifests per page (in the newest-first mode, the maximum logical rows per page, where the adjacent members of one backup set count as a single row). Values below 1 fall back to `LatticeApiBackupOptions.DefaultListPageSize`; values above `MaxListPageSize` are clamped to it.
- `string? PageToken` - the exclusive continuation cursor. In the default order this is the backup id of the last manifest on the previous page; in the newest-first mode it is the opaque `BackupCatalogPage.NextPageToken`. `null` (the default) starts from the beginning.
- `bool OrderByCreatedDescending` - when set, returns the catalog newest-first (by capture time) with backup-set members kept adjacent, and enables the filter predicates below. In this mode every catalogued backup is listed, each member of an incremental chain included (the chain is described per backup by `DescribeBackupAsync`). This mode is served efficiently from a maintained backup-catalog index; when that index is not hosted, or cannot catch up to the catalog within five seconds (it is draining a burst of captures, or rebuilding after falling off the catalog's write-ahead log), the listing is answered from a full catalog scan with the same ordering, filtering, and cursor semantics, so a lagging index never hides a catalogued backup. When `false` (the default) the listing keeps the ascending-by-backup-id order and ignores the filters.
- `BackupKind? Kind` - optional exact kind filter (full or incremental). Applied only in newest-first mode.
- `string? NamePrefix` - optional case-insensitive starts-with filter on the row's display name. Applied only in newest-first mode.
- `string? TreeId` - optional exact scope tree-id filter. Applied only in newest-first mode.
- `string? CreatedPrefix` - optional starts-with filter on the created timestamp rendered as the invariant UTC string `yyyy-MM-dd HH:mm:ss`. Applied only in newest-first mode.
- `bool ActiveTenantOnly` - when set, lists only the backups of trees the caller's active tenant owns. The tenant is never taken from the request: it is the caller's validated active-tenant assertion, or the reserved default tenant when the call asserts none, and an assertion the caller may not make is refused. It matters most for the default tenant: a platform operator asserting no tenant may read every tenant's backups, and this narrows the listing to the default tenant's own (bare) trees. A backup of a platform tree belongs to no tenant. The narrowing happens before the page is cut, so every page but the last is full. `false` (the default) lists every backup the caller may read.

### `BackupCatalogPage`

One page of the catalog.

- `IReadOnlyList<BackupManifest> Entries` - the manifests on this page (defaults to empty), in the request's order: ascending by backup id by default, or newest-first with backup-set members adjacent when `OrderByCreatedDescending` is set.
- `string? NextPageToken` - the cursor to pass back in the next request, or `null` on the final page.
- `string? Tenant` - the tenant the page was narrowed to when the request set `ActiveTenantOnly`, or `null` for an unnarrowed page. A caller that asked for a narrowed page and reads `null` here was answered by a server that predates the narrowing.

### `BackupChainDescription`

A backup and its restore chain.

- Constructor: `BackupChainDescription(BackupManifest manifest, IReadOnlyList<string> chainBackupIds)`. Throws `ArgumentNullException` when either is null.
- `BackupManifest Manifest` - the described backup's manifest.
- `IReadOnlyList<string> ChainBackupIds` - the ordered ancestor chain (base first) needed to restore it, as far as the catalog holds it: the walk reads the catalog only and ends at the first ancestor it cannot find there.

### `BackupInventoryReport`

A catalog-wide inventory summary.

- Constructor: `BackupInventoryReport(long totalBackupCount, long totalCatalogBytes, long fullBackupCount, long incrementalBackupCount, DateTimeOffset? oldestBackupUtc, DateTimeOffset? newestBackupUtc, long captureFailureCount, long restoreFailureCount, long bytesReclaimed)`.
- Properties: `long TotalBackupCount`, `long TotalCatalogBytes`, `long FullBackupCount`, `long IncrementalBackupCount`, `DateTimeOffset? OldestBackupUtc`, `DateTimeOffset? NewestBackupUtc`, `long CaptureFailureCount`, `long RestoreFailureCount`, `long BytesReclaimed`.

The counts and byte totals are computed from the durable catalog (excluding manifests the caller may not read); the failure and bytes-reclaimed tallies are the process-lifetime figures from the in-memory metric registry of the silo that serves the call, and `BytesReclaimed` counts retention passes only, not a backup deleted through the facade.

### `BackupScopeCapabilities`

The allowed-operation set the read-only capability probe reports for one scope. Every flag is default-deny (`false` means "not known to be permitted"), and the flags are advisory: the server still authorizes each real operation fail-closed. The probe distinguishes the two authorization grants the access gate models - one covering list / read / capture / delete, the other covering restore - so the capture, incremental, list, and delete flags move together and the restore flag is separate.

- `required BackupScopeSelector Scope` - the probed scope.
- `bool CanList` - whether the caller may list / read / describe backups in the scope.
- `bool CanCapture` - whether the caller may capture a full backup of the scope.
- `bool CanCaptureIncremental` - whether the caller may capture an incremental backup of the scope.
- `bool CanRestore` - whether the caller may restore a backup into the scope.
- `bool CanDelete` - whether the caller may delete a backup in the scope.

### `BackupScopeStatus`

A single scope's schedule and last-run status.

- Constructor: `BackupScopeStatus(BackupScopeSelector scope, bool fullScheduleRegistered, bool incrementalScheduleRegistered, DateTimeOffset? lastFullRunUtc, DateTimeOffset? lastFullSuccessUtc, DateTimeOffset? lastIncrementalRunUtc, DateTimeOffset? lastIncrementalSuccessUtc, BackupScopeRunOutcome lastRunOutcome, int chainDepth, TimeSpan? runtimeFullBackupInterval = null, TimeSpan? runtimeIncrementalBackupInterval = null)`. Throws `ArgumentNullException` when `scope` is null.
- Properties: `BackupScopeSelector Scope`, `bool FullScheduleRegistered`, `bool IncrementalScheduleRegistered`, `DateTimeOffset? LastFullRunUtc`, `DateTimeOffset? LastFullSuccessUtc`, `DateTimeOffset? LastIncrementalRunUtc`, `DateTimeOffset? LastIncrementalSuccessUtc`, `BackupScopeRunOutcome LastRunOutcome`, `int ChainDepth`, `TimeSpan? RuntimeFullBackupInterval`, `TimeSpan? RuntimeIncrementalBackupInterval` (the runtime-registered full / incremental cadence, `null` when none is registered).

## Serialization aliases

### `ApiBackupTypeAliases`

A public static class holding the stable Orleans serialization alias constants for the facade's model records: `AliasPrefix` (`oib.`), `BackupCatalogRequest` (`oib.cr`), `BackupCatalogPage` (`oib.cp`), `BackupChainDescription` (`oib.cd`), `BackupInventoryReport` (`oib.ir`), `BackupScopeStatus` (`oib.st`), and `BackupScopeCapabilities` (`oib.ca`). Referenced by the `[Alias(...)]` attributes on those records so the wire contract stays stable across renames; a consumer does not normally reference it directly.
