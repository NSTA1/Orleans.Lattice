namespace Orleans.Lattice.Backup;

/// <summary>
/// Existence-oracle concealment for the restore engine: authorization runs before
/// any outcome that would reveal whether a backup or backup set exists, and every
/// refusal a caller without cluster-wide backup authority sees is one uniform
/// denial that names neither the hidden tree nor the hidden member.
/// </summary>
internal sealed partial class LatticeBackupRestoreService
{
    /// <summary>
    /// Reads the manifest a restore request names and authorizes the caller over
    /// it, returning the resolved target tree and effective restore scope.
    /// </summary>
    /// <remarks>
    /// <para>
    /// An absent backup and a backup the caller is not authorized over produce the
    /// same <see cref="LatticeAuthorizationDeniedException"/> for a caller that does
    /// not hold cluster-wide <see cref="LatticeOperation.Backup"/> authority: the
    /// gate's own denial would otherwise name the tree the manifest was captured
    /// from (or the target derived from it), and the "no such backup" diagnostic
    /// would answer whether the id exists at all. A caller holding the wide grant
    /// could enumerate the catalog anyway, so it keeps the precise diagnostic.
    /// </para>
    /// <para>
    /// When the request names its own target tree, the caller's authority over
    /// that target is checked first on both paths, so a caller that cannot restore
    /// into the tree it named is told so identically whether or not the backup
    /// exists. A tenant-isolation refusal of an explicitly named target is a
    /// function of the name alone and is not concealed.
    /// </para>
    /// </remarks>
    private async Task<(BackupManifest Target, string TargetTreeId, BackupScopeSelector EffectiveScope)>
        ResolveAuthorizedRestoreAsync(
            LatticeRestoreRequest request,
            bool authorizeCapturedSource,
            bool rejectReservedTarget,
            CancellationToken cancellationToken)
    {
        var target = await ReadManifestAsync(request.BackupId, cancellationToken).ConfigureAwait(false);
        if (target is null)
        {
            if (request.TargetTreeId is not null)
            {
                var requestedScope = request.Scope is null
                    ? BackupScopeSelector.WholeTree(request.TargetTreeId)
                    : Retarget(request.Scope, request.TargetTreeId);
                await ConcealDenialAsync(
                    request.BackupId,
                    concealIsolation: false,
                    () => authorizer.AuthorizeRestoreAsync(requestedScope, cancellationToken).AsTask(),
                    cancellationToken).ConfigureAwait(false);
            }

            if (await HoldsClusterWideBackupGrantAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new LatticeRestoreValidationException(
                    $"No backup with id '{request.BackupId}' exists in the catalog or sink.");
            }

            throw BackupDenied(request.BackupId);
        }

        var targetTreeId = request.TargetTreeId ?? target.Scope.TreeId;
        if (rejectReservedTarget)
        {
            BackupConstants.ThrowIfReservedTree(targetTreeId, nameof(request));
        }

        BackupScopeSelector effectiveScope;
        try
        {
            effectiveScope = ResolveEffectiveScope(request.Scope, target.Scope, targetTreeId);
        }
        catch (LatticeRestoreValidationException)
        {
            // The diagnostic quotes the captured scope, so it is shown only to a
            // caller that could have restored the whole backup anyway.
            if (!await MayObserveBackupAsync(target, targetTreeId, cancellationToken).ConfigureAwait(false))
            {
                throw BackupDenied(request.BackupId);
            }

            throw;
        }

        await ConcealDenialAsync(
            request.BackupId,
            concealIsolation: request.TargetTreeId is null,
            () => authorizer.AuthorizeRestoreAsync(effectiveScope, cancellationToken).AsTask(),
            cancellationToken).ConfigureAwait(false);

        if (authorizeCapturedSource)
        {
            await AuthorizeCapturedSourcesConcealedAsync(
                request.BackupId, [target], effectiveScope, targetTreeId, cancellationToken).ConfigureAwait(false);
        }

        return (target, targetTreeId, effectiveScope);
    }

    /// <summary>
    /// Runs <see cref="AuthorizeCapturedSourcesAsync"/>, replacing a refusal that
    /// would name a captured source tree with the uniform backup denial.
    /// </summary>
    private Task AuthorizeCapturedSourcesConcealedAsync(
        string backupId,
        IReadOnlyList<BackupManifest> manifests,
        BackupScopeSelector effectiveScope,
        string targetTreeId,
        CancellationToken cancellationToken) =>
        ConcealDenialAsync(
            backupId,
            concealIsolation: true,
            () => AuthorizeCapturedSourcesAsync(manifests, effectiveScope, targetTreeId, cancellationToken),
            cancellationToken);

    /// <summary>
    /// Runs an authorization check and, for a caller without cluster-wide backup
    /// authority, replaces its refusal with <see cref="BackupDenied"/>.
    /// </summary>
    private async Task ConcealDenialAsync(
        string backupId,
        bool concealIsolation,
        Func<Task> check,
        CancellationToken cancellationToken)
    {
        try
        {
            await check().ConfigureAwait(false);
        }
        catch (LatticeAuthorizationDeniedException)
        {
            if (await HoldsClusterWideBackupGrantAsync(cancellationToken).ConfigureAwait(false))
            {
                throw;
            }

            throw BackupDenied(backupId);
        }
        catch (LatticeBackupTenantIsolationException) when (concealIsolation)
        {
            if (await HoldsClusterWideBackupGrantAsync(cancellationToken).ConfigureAwait(false))
            {
                throw;
            }

            throw BackupDenied(backupId);
        }
    }

    /// <summary>
    /// Returns whether the caller could restore the whole of
    /// <paramref name="manifest"/> into <paramref name="targetTreeId"/>, and so may
    /// be told about its captured scope.
    /// </summary>
    private async Task<bool> MayObserveBackupAsync(
        BackupManifest manifest, string targetTreeId, CancellationToken cancellationToken)
    {
        if (!await IsAuthorizedAsync(
                LatticeOperation.Restore, Retarget(manifest.Scope, targetTreeId), cancellationToken)
            .ConfigureAwait(false))
        {
            return false;
        }

        return string.Equals(manifest.Scope.TreeId, targetTreeId, StringComparison.Ordinal)
            || await IsAuthorizedAsync(LatticeOperation.Backup, manifest.Scope, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns whether the caller holds <see cref="LatticeOperation.Backup"/> over
    /// every tree, the authority under which it could enumerate the whole catalog
    /// and so learns nothing from an existence-revealing diagnostic.
    /// </summary>
    private Task<bool> HoldsClusterWideBackupGrantAsync(CancellationToken cancellationToken) =>
        IsAuthorizedAsync(LatticeOperation.Backup, BackupScopeSelector.WholeTree("*"), cancellationToken);

    /// <summary>
    /// A non-throwing probe of the authorization seam: a capability or tenancy
    /// refusal is reported as <c>false</c>.
    /// </summary>
    private async Task<bool> IsAuthorizedAsync(
        LatticeOperation operation, BackupScopeSelector scope, CancellationToken cancellationToken)
    {
        try
        {
            if (operation == LatticeOperation.Backup)
            {
                await authorizer.AuthorizeBackupAsync(scope, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await authorizer.AuthorizeRestoreAsync(scope, cancellationToken).ConfigureAwait(false);
            }

            return true;
        }
        catch (LatticeAuthorizationDeniedException)
        {
            return false;
        }
        catch (LatticeBackupTenantIsolationException)
        {
            return false;
        }
    }

    private static LatticeAuthorizationDeniedException BackupDenied(string backupId) =>
        new($"Access denied: the caller is not authorized over backup '{backupId}', or no such backup exists.");

    private static LatticeAuthorizationDeniedException SetDenied(string setId) =>
        new($"Access denied: the caller is not authorized over backup set '{setId}', or no such set exists.");
}
