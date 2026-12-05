using Orleans.Lattice.Api.Operations;
using Orleans.Lattice.Backup;
using Orleans.Lattice.Operations;

namespace Orleans.Lattice.Api.Backup;

/// <summary>
/// The accept-then-poll half of the backup facade (#4122): the
/// <see cref="ILatticeBackupOperations"/> verbs and their start cores. Every start
/// authorizes with the facade's tenant composition and gate, on the composed scope,
/// before the work is handed to the shared coordinator.
/// </summary>
internal sealed partial class LatticeBackupControl
{
    /// <inheritdoc />
    public async Task<LatticeOperationHandle> StartBackupAsync(
        LatticeBackupCaptureRequest request,
        string? operationId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var (_, launch) = await StartCaptureCoreAsync(request, LatticeOperationKey.ValidateOrGenerate(operationId), cancellationToken)
            .ConfigureAwait(false);
        return LatticeOperationMapping.ToHandle(launch);
    }

    /// <inheritdoc />
    public async Task<LatticeOperationHandle> StartIncrementalBackupAsync(
        LatticeBackupIncrementalCaptureRequest request,
        string? operationId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var (_, launch) = await StartIncrementalCaptureCoreAsync(
            request, LatticeOperationKey.ValidateOrGenerate(operationId), cancellationToken).ConfigureAwait(false);
        return LatticeOperationMapping.ToHandle(launch);
    }

    /// <inheritdoc />
    public async Task<LatticeOperationHandle> StartBackupSetAsync(
        LatticeBackupSetCaptureRequest request,
        string? operationId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var (_, launch) = await StartSetCaptureCoreAsync(request, LatticeOperationKey.ValidateOrGenerate(operationId), cancellationToken)
            .ConfigureAwait(false);
        return LatticeOperationMapping.ToHandle(launch);
    }

    /// <inheritdoc />
    public async Task<LatticeOperationHandle> StartRestoreAsync(
        LatticeRestoreRequest request,
        string? operationId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var (_, launch) = await StartRestoreCoreAsync(request, LatticeOperationKey.ValidateOrGenerate(operationId), cancellationToken)
            .ConfigureAwait(false);
        return LatticeOperationMapping.ToHandle(launch);
    }

    /// <inheritdoc />
    public async Task<LatticeOperationHandle> StartColdRestoreAsync(
        LatticeRestoreRequest request,
        string? operationId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var (_, launch) = await StartColdRestoreCoreAsync(request, LatticeOperationKey.ValidateOrGenerate(operationId), cancellationToken)
            .ConfigureAwait(false);
        return LatticeOperationMapping.ToHandle(launch);
    }

    /// <inheritdoc />
    public async Task<LatticeOperationHandle> StartBackupHealthCheckAsync(
        string backupId,
        string? operationId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(backupId);
        var (_, launch) = await StartHealthCheckCoreAsync(backupId, LatticeOperationKey.ValidateOrGenerate(operationId), cancellationToken)
            .ConfigureAwait(false);
        return LatticeOperationMapping.ToHandle(launch);
    }

    /// <inheritdoc />
    public async Task<LatticeOperationHandle> StartCatalogRebuildAsync(
        string? operationId = null,
        CancellationToken cancellationToken = default)
    {
        var (_, launch) = await StartCatalogRebuildCoreAsync(LatticeOperationKey.ValidateOrGenerate(operationId), cancellationToken)
            .ConfigureAwait(false);
        return LatticeOperationMapping.ToHandle(launch);
    }

    /// <inheritdoc />
    public async Task<LatticeOperationHandle> StartCatalogScrubAsync(
        bool pruneOrphans = false,
        string? operationId = null,
        CancellationToken cancellationToken = default)
    {
        var (_, launch) = await StartCatalogScrubCoreAsync(pruneOrphans, LatticeOperationKey.ValidateOrGenerate(operationId), cancellationToken)
            .ConfigureAwait(false);
        return LatticeOperationMapping.ToHandle(launch);
    }

    /// <inheritdoc />
    public async Task<LatticeOperationStatus?> GetOperationStatusAsync(
        string operationId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationId);

        var tenant = await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false);
        var record = await _operations.Runner.GetAsync(tenant.Value, operationId).ConfigureAwait(false);
        return record is not null && await IsVisibleAsync(record, cancellationToken).ConfigureAwait(false)
            ? LatticeOperationMapping.ToStatus(record)
            : null;
    }

    /// <inheritdoc />
    public async Task<LatticeOperationPage> ListOperationsAsync(
        LatticeOperationListRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        var tenant = await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false);
        var (records, next) = await _operations.Runner
            .ListAsync(tenant.Value, BackupOperationKinds.Prefix, request.PageToken, request.EffectivePageSize)
            .ConfigureAwait(false);

        var visible = new List<LatticeOperationStatus>(records.Count);
        foreach (var record in records)
        {
            if (await IsVisibleAsync(record, cancellationToken).ConfigureAwait(false))
            {
                visible.Add(LatticeOperationMapping.ToStatus(record));
            }
        }

        return new LatticeOperationPage { Operations = visible, NextPageToken = next };
    }

    /// <inheritdoc />
    public async Task<LatticeOperationStatus?> CancelOperationAsync(
        string operationId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationId);

        var tenant = await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false);
        var record = await _operations.Runner.GetAsync(tenant.Value, operationId).ConfigureAwait(false);
        if (record is null || !await IsVisibleAsync(record, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        // Visible, so its existence is no secret; cancelling needs the grant that
        // starting it needed, and a caller without it is refused outright.
        foreach (var scope in BackupOperationScopes.FromOperation(record.TreeIds, record.Attributes)!)
        {
            if (RequiresRestoreGrant(record.Kind))
            {
                await _authorizer.AuthorizeRestoreAsync(scope, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await _authorizer.AuthorizeBackupAsync(scope, cancellationToken).ConfigureAwait(false);
            }
        }

        var cancelled = await _operations.Runner.RequestCancelAsync(tenant.Value, operationId).ConfigureAwait(false);
        return cancelled is null ? null : LatticeOperationMapping.ToStatus(cancelled);
    }

    private async Task<(string TenantId, LatticeOperationLaunch<LatticeBackupCaptureResult> Launch)> StartCaptureCoreAsync(
        LatticeBackupCaptureRequest request,
        string operationId,
        CancellationToken cancellationToken)
    {
        // Caller-supplied scope: composed once under the active tenant, then used
        // for both the gate and the capture so the authorized tree and the
        // captured tree can never diverge.
        var scope = await ResolveEffectiveScopeAsync(request.Scope, cancellationToken).ConfigureAwait(false);
        if (!ReferenceEquals(scope, request.Scope))
        {
            request = request with { Scope = scope };
        }

        await _authorizer.AuthorizeBackupAsync(scope, cancellationToken).ConfigureAwait(false);
        var tenantId = (await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false)).Value;
        var launch = await _operations.StartCaptureAsync(tenantId, operationId, request, [scope]).ConfigureAwait(false);
        return (tenantId, launch);
    }

    private async Task<(string TenantId, LatticeOperationLaunch<LatticeBackupCaptureResult> Launch)> StartIncrementalCaptureCoreAsync(
        LatticeBackupIncrementalCaptureRequest request,
        string operationId,
        CancellationToken cancellationToken)
    {
        // Caller-supplied scope: composed once, then used for both the gate and
        // the incremental capture.
        var scope = await ResolveEffectiveScopeAsync(request.Scope, cancellationToken).ConfigureAwait(false);
        if (!ReferenceEquals(scope, request.Scope))
        {
            request = request with { Scope = scope };
        }

        await _authorizer.AuthorizeBackupAsync(scope, cancellationToken).ConfigureAwait(false);
        var tenantId = (await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false)).Value;
        var launch = await _operations.StartIncrementalCaptureAsync(tenantId, operationId, request, [scope])
            .ConfigureAwait(false);
        return (tenantId, launch);
    }

    private async Task<(string TenantId, LatticeOperationLaunch<LatticeBackupSetCaptureResult> Launch)> StartSetCaptureCoreAsync(
        LatticeBackupSetCaptureRequest request,
        string operationId,
        CancellationToken cancellationToken)
    {
        // Every member scope is caller-supplied, so each is composed under the
        // active tenant before anything is authorized. Rebuilt through the primary
        // constructor rather than a `with` clone so the "one scope per distinct
        // tree" guard re-runs over the composed ids.
        request = await ResolveEffectiveSetRequestAsync(request, cancellationToken).ConfigureAwait(false);

        // Authorize every member scope fail-closed before any tree is touched, so
        // a set that includes even one forbidden scope is rejected in full rather
        // than partially captured.
        foreach (var scope in request.Scopes)
        {
            await _authorizer.AuthorizeBackupAsync(scope, cancellationToken).ConfigureAwait(false);
        }

        var tenantId = (await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false)).Value;
        var launch = await _operations.StartSetCaptureAsync(tenantId, operationId, request, request.Scopes)
            .ConfigureAwait(false);
        return (tenantId, launch);
    }

    private async Task<(string TenantId, LatticeOperationLaunch<LatticeRestoreResult> Launch)> StartRestoreCoreAsync(
        LatticeRestoreRequest request,
        string operationId,
        CancellationToken cancellationToken)
    {
        // Derive the target scope to authorize: the explicit target tree when
        // supplied, else the tree the backup was captured from. When neither can
        // be resolved the gate is NOT skipped - see
        // ResolveRestoreAuthorizationScope, which falls back to the reserved
        // catalog tree so the check stays total.
        //
        // MIXED SITE - the two branches are NOT equivalent. An explicit
        // TargetTreeId is a caller-supplied, tenant-local name and is composed
        // under the active tenant (and written back onto the request, so the gate
        // and the restore engine target the same tree). A target falling back to
        // the manifest's captured scope is already the effective id the capture
        // recorded, so it is used verbatim: composing it would double-scope it, or
        // silently re-attribute another tenant's backup to this caller.
        var manifest = await _catalog.GetAsync(request.BackupId, cancellationToken).ConfigureAwait(false);
        string? targetTreeId;
        if (request.TargetTreeId is { } requestedTarget)
        {
            targetTreeId = await ResolveEffectiveTreeIdAsync(requestedTarget, cancellationToken)
                .ConfigureAwait(false);
            if (!ReferenceEquals(targetTreeId, requestedTarget))
            {
                request = request with { TargetTreeId = targetTreeId };
            }
        }
        else
        {
            targetTreeId = manifest?.Scope.TreeId;
        }

        var authorizedScope = ResolveRestoreAuthorizationScope(targetTreeId, request.Scope);
        await AuthorizeRestoreTargetAsync(request, manifest, authorizedScope, cancellationToken).ConfigureAwait(false);

        var tenantId = (await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false)).Value;
        var launch = await _operations.StartRestoreAsync(tenantId, operationId, request, [authorizedScope])
            .ConfigureAwait(false);
        return (tenantId, launch);
    }

    private async Task<(string TenantId, LatticeOperationLaunch<LatticeRestoreResult> Launch)> StartColdRestoreCoreAsync(
        LatticeRestoreRequest request,
        string operationId,
        CancellationToken cancellationToken)
    {
        // Derive the target scope to authorize from the SINK, not the catalog: a
        // cold restore runs precisely when the catalog may be gone, so the target
        // tree is resolved from the explicit request or the sink-held manifest. When
        // neither resolves the gate is NOT skipped - see
        // ResolveRestoreAuthorizationScope, which falls back to the reserved catalog
        // tree so the check stays total.
        //
        // MIXED SITE, exactly as StartRestoreCoreAsync: the caller-supplied target is
        // composed, the sink-manifest-derived one is already effective and is left
        // alone.
        var manifest = await _sink.ReadManifestAsync(request.BackupId, cancellationToken).ConfigureAwait(false);
        string? targetTreeId;
        if (request.TargetTreeId is { } requestedTarget)
        {
            targetTreeId = await ResolveEffectiveTreeIdAsync(requestedTarget, cancellationToken)
                .ConfigureAwait(false);
            if (!ReferenceEquals(targetTreeId, requestedTarget))
            {
                request = request with { TargetTreeId = targetTreeId };
            }
        }
        else
        {
            targetTreeId = manifest?.Scope.TreeId;
        }

        var authorizedScope = ResolveRestoreAuthorizationScope(targetTreeId, request.Scope);
        await AuthorizeRestoreTargetAsync(request, manifest, authorizedScope, cancellationToken).ConfigureAwait(false);

        var tenantId = (await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false)).Value;
        var launch = await _operations.StartColdRestoreAsync(tenantId, operationId, request, [authorizedScope])
            .ConfigureAwait(false);
        return (tenantId, launch);
    }

    /// <summary>
    /// Authorizes a restore's target scope. An explicit target is a caller-supplied
    /// name and is authorized as before, so its denial may name it. A target derived
    /// from the backup's manifest is not the caller's to know: the denial for an
    /// absent backup (authorized over the catalog tree) and the denial for a backup
    /// outside the caller's grant (naming its captured tree) used to differ, which
    /// made the backup id an existence oracle that also disclosed the tree. Unless
    /// the caller holds the tenant-wide (or cluster-wide) grant, which already lists
    /// every backup its tenant can hold, both now receive the single
    /// <see cref="BackupDenied"/> that names only the supplied id.
    /// </summary>
    private async ValueTask AuthorizeRestoreTargetAsync(
        LatticeRestoreRequest request,
        BackupManifest? manifest,
        BackupScopeSelector authorizedScope,
        CancellationToken cancellationToken)
    {
        if (request.TargetTreeId is null)
        {
            if (manifest is not null
                && await IsRestoreAuthorizedAsync(authorizedScope, cancellationToken).ConfigureAwait(false))
            {
                return;
            }

            var prefix = await ResolveTenantTreePrefixAsync(cancellationToken).ConfigureAwait(false);
            if (!await IsBackupAuthorizedAsync(WideScope(prefix), cancellationToken).ConfigureAwait(false))
            {
                throw BackupDenied(request.BackupId);
            }
        }

        await _authorizer.AuthorizeRestoreAsync(authorizedScope, cancellationToken).ConfigureAwait(false);
    }

    private async Task<(string TenantId, LatticeOperationLaunch<BackupHealthReport> Launch)> StartHealthCheckCoreAsync(
        string backupId,
        string operationId,
        CancellationToken cancellationToken)
    {
        // The operation is recorded over the manifest's own scope, so its
        // visibility and cancel are authorized against the backup's own tree.
        var manifest = await AuthorizeBackupIdAsync(
                backupId,
                await _catalog.GetAsync(backupId, cancellationToken).ConfigureAwait(false),
                cancellationToken).ConfigureAwait(false)
            ?? throw new KeyNotFoundException($"No backup with id '{backupId}' exists in the catalog.");

        var tenantId = (await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false)).Value;
        var launch = await _operations.StartHealthCheckAsync(tenantId, operationId, backupId, [manifest.Scope])
            .ConfigureAwait(false);
        return (tenantId, launch);
    }

    private async Task<(string TenantId, LatticeOperationLaunch<BackupCatalogRebuildReport> Launch)> StartCatalogRebuildCoreAsync(
        string operationId,
        CancellationToken cancellationToken)
    {
        // Cluster-wide administrative action: authorized fail-closed at the reserved
        // catalog tree with the Restore authority.
        // The catalog tree is a platform-owned constant, never tenant-composed.
        var catalogScope = BackupScopeSelector.WholeTree(BackupConstants.CatalogTree);
        await _authorizer.AuthorizeRestoreAsync(catalogScope, cancellationToken).ConfigureAwait(false);
        var tenantId = (await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false)).Value;
        var launch = await _operations.StartCatalogRebuildAsync(tenantId, operationId, [catalogScope])
            .ConfigureAwait(false);
        return (tenantId, launch);
    }

    private async Task<(string TenantId, LatticeOperationLaunch<BackupCatalogScrubReport> Launch)> StartCatalogScrubCoreAsync(
        bool pruneOrphans,
        string operationId,
        CancellationToken cancellationToken)
    {
        // As StartCatalogRebuildCoreAsync: the catalog tree, the Restore authority.
        var catalogScope = BackupScopeSelector.WholeTree(BackupConstants.CatalogTree);
        await _authorizer.AuthorizeRestoreAsync(catalogScope, cancellationToken).ConfigureAwait(false);
        var tenantId = (await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false)).Value;
        var launch = await _operations.StartCatalogScrubAsync(tenantId, operationId, pruneOrphans, [catalogScope])
            .ConfigureAwait(false);
        return (tenantId, launch);
    }

    /// <summary>
    /// Whether the caller may see an operation: it must be a backup kind, its
    /// recorded scopes must decode, and the caller must hold the read grant - or,
    /// for a restore, the restore grant - over every one of them. Anything else is
    /// reported as not found, so an operation's existence is never disclosed.
    /// </summary>
    private async ValueTask<bool> IsVisibleAsync(LatticeOperationRecord record, CancellationToken cancellationToken)
    {
        if (!record.Kind.StartsWith(BackupOperationKinds.Prefix, StringComparison.Ordinal)
            || BackupOperationScopes.FromOperation(record.TreeIds, record.Attributes) is not { } scopes)
        {
            return false;
        }

        var restoreKind = RequiresRestoreGrant(record.Kind);
        foreach (var scope in scopes)
        {
            if (!await IsReadAuthorizedAsync(scope, cancellationToken).ConfigureAwait(false)
                && !(restoreKind && await IsRestoreAuthorizedAsync(scope, cancellationToken).ConfigureAwait(false)))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Whether starting (and so cancelling) an operation of <paramref name="kind"/>
    /// needs the restore grant rather than the backup grant: a restore, or a
    /// cluster-wide catalog rebuild or scrub, which is authorized at the reserved
    /// catalog tree with the restore authority.
    /// </summary>
    private static bool RequiresRestoreGrant(string kind) =>
        string.Equals(kind, BackupOperationKinds.Restore, StringComparison.Ordinal)
        || string.Equals(kind, BackupOperationKinds.ColdRestore, StringComparison.Ordinal)
        || string.Equals(kind, BackupOperationKinds.CatalogRebuild, StringComparison.Ordinal)
        || string.Equals(kind, BackupOperationKinds.CatalogScrub, StringComparison.Ordinal);
}
