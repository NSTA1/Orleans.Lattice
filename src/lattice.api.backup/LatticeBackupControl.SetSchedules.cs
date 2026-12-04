using Orleans.Lattice.Backup;

namespace Orleans.Lattice.Api.Backup;

/// <summary>
/// The backup-set schedule verbs of the facade (issue #6067). A schedule's name is
/// tenant local and composed under the caller's tenant; its trees are composed the
/// same way and authorized fail-closed - every tree it captures, plus the
/// tenant-wide (or cluster-wide) scope when it also captures trees created later -
/// before the schedule's grain is reached, because a reminder-driven run has no
/// caller to authorize.
/// </summary>
internal sealed partial class LatticeBackupControl
{
    // The authorization sentinels a rule uses to stand for every tree: the whole
    // cluster ("*"), or a whole tenant ("t/{tenant}/*"). They mirror
    // Orleans.Lattice.Auth LatticeScope.ClusterWide / TenantWide, which the core
    // reserves as uncreatable tree ids.
    private const string ClusterWideSentinel = "*";
    private const string TenantWideSentinelSuffix = "*";

    /// <inheritdoc />
    public async Task<BackupSetScheduleStatus> ScheduleBackupSetAsync(
        LatticeBackupSetScheduleRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        // A request decoded from the wire (or copied with `with`) never ran its
        // constructor; rebuild it through the constructor so every branch below
        // sees a validated request.
        request = new LatticeBackupSetScheduleRequest(
            request.Name, request.Membership, request.Scopes, request.Interval,
            request.RetentionKeepLast, request.RetentionMaxAge, request.CrossTreeConsistent,
            request.IncludeNewTrees, request.ExcludedTreePrefixes);
        var prefix = await ResolveTenantTreePrefixAsync(cancellationToken).ConfigureAwait(false);

        LatticeBackupSetScheduleRequest effective;
        BackupSetScheduleTarget target;
        if (request.Membership == BackupSetMembershipMode.Explicit)
        {
            var scopes = new List<BackupScopeSelector>(request.Scopes.Count);
            foreach (var scope in request.Scopes)
            {
                var composed = await ResolveEffectiveScopeAsync(scope, cancellationToken).ConfigureAwait(false);
                await _authorizer.AuthorizeBackupAsync(composed, cancellationToken).ConfigureAwait(false);
                scopes.Add(composed);
            }

            // Rebuilt through the constructor so the one-scope-per-tree guard
            // re-runs over the composed ids.
            effective = new LatticeBackupSetScheduleRequest(
                request.Name, request.Membership, scopes, request.Interval,
                request.RetentionKeepLast, request.RetentionMaxAge, request.CrossTreeConsistent);
            target = new BackupSetScheduleTarget(prefix, scopes, Array.Empty<string>());
        }
        else
        {
            var excluded = request.ExcludedTreePrefixes.Select(p => (prefix ?? string.Empty) + p).ToList();
            var resolved = await BackupSetMembership.ResolveAllTreesAsync(_grainFactory, prefix, excluded, cancellationToken)
                .ConfigureAwait(false);
            if (request.IncludeNewTrees)
            {
                // Trees created later are captured with no caller to authorize them
                // against, so the grant must already cover every tree the tenant (or
                // cluster) can hold.
                await _authorizer.AuthorizeBackupAsync(WideScope(prefix), cancellationToken).ConfigureAwait(false);
            }

            foreach (var scope in resolved)
            {
                await _authorizer.AuthorizeBackupAsync(scope, cancellationToken).ConfigureAwait(false);
            }

            effective = request;
            target = new BackupSetScheduleTarget(
                prefix, request.IncludeNewTrees ? Array.Empty<BackupScopeSelector>() : resolved, excluded);
        }

        // Re-registering a name replaces that schedule, and its next run applies
        // the new retention to the sets it already retains - deleting backups of
        // trees the new request may not name. The caller must therefore hold the
        // grant over the existing schedule (its trees and every retained set's
        // members) as well as over the new request. The new request is authorized
        // first and the existing schedule refused with the uniform denial, so a
        // caller without the grant learns nothing about which names are taken
        // (issue #6292).
        var grain = SetScheduleGrain(prefix, request.Name);
        var existing = await grain.GetStatusAsync().ConfigureAwait(false);
        if (existing is not null
            && !await IsScheduleAuthorizedAsync(existing, prefix, cancellationToken).ConfigureAwait(false))
        {
            throw ScheduleDenied(request.Name);
        }

        return await grain.ScheduleAsync(effective, target).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<bool> CancelBackupSetScheduleAsync(
        string name,
        CancellationToken cancellationToken = default)
    {
        var (grain, status, _) = await AuthorizeExistingScheduleAsync(name, cancellationToken).ConfigureAwait(false);
        return status is not null && await grain.PauseAsync().ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<bool> RemoveBackupSetScheduleAsync(
        string name,
        bool deleteRetainedSets,
        CancellationToken cancellationToken = default)
    {
        var (grain, status, _) = await AuthorizeExistingScheduleAsync(name, cancellationToken).ConfigureAwait(false);
        return status is not null && await grain.RemoveAsync(deleteRetainedSets).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<BackupSetScheduleStatus?> GetBackupSetScheduleStatusAsync(
        string name,
        CancellationToken cancellationToken = default)
    {
        var (_, status, _) = await AuthorizeExistingScheduleAsync(name, cancellationToken).ConfigureAwait(false);
        return status;
    }

    /// <inheritdoc />
    public async Task<BackupSetScheduleRunProgress?> GetBackupSetScheduleProgressAsync(
        string name,
        CancellationToken cancellationToken = default)
    {
        var (_, status, _) = await AuthorizeExistingScheduleAsync(name, cancellationToken).ConfigureAwait(false);
        if (status is null)
        {
            throw new KeyNotFoundException($"No backup-set schedule is named '{name}'.");
        }

        return status.CurrentRun;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<BackupSetScheduleStatus>> ListBackupSetSchedulesAsync(
        CancellationToken cancellationToken = default)
    {
        var prefix = await ResolveTenantTreePrefixAsync(cancellationToken).ConfigureAwait(false);
        var registry = _grainFactory.GetGrain<IBackupSetScheduleRegistryGrain>(IBackupSetScheduleRegistryGrain.SingletonKey);
        var listed = new List<BackupSetScheduleStatus>();
        foreach (var (scheduleKey, effectiveName) in await registry.ListAsync().ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!IsInTenant(effectiveName, prefix))
            {
                continue;
            }

            var status = await _grainFactory.GetGrain<ILatticeBackupSetSchedulerGrain>(scheduleKey)
                .GetStatusAsync().ConfigureAwait(false);
            if (status is not null && await IsScheduleAuthorizedAsync(status, prefix, cancellationToken).ConfigureAwait(false))
            {
                listed.Add(status);
            }
        }

        return listed;
    }

    /// <inheritdoc />
    public async Task<bool> RunBackupSetScheduleNowAsync(
        string name,
        CancellationToken cancellationToken = default)
    {
        var (grain, status, _) = await AuthorizeExistingScheduleAsync(name, cancellationToken).ConfigureAwait(false);
        if (status is null)
        {
            throw new KeyNotFoundException($"No backup-set schedule is named '{name}'.");
        }

        return await grain.RunNowAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Resolves the named schedule in the caller's tenant and authorizes the caller
    /// over it fail-closed, returning a <see langword="null"/> status when no
    /// schedule has the name.
    /// </summary>
    /// <remarks>
    /// Absent and unauthorized names are indistinguishable to a caller without the
    /// grant (issue #6292). A schedule's authorization scopes are read from its own
    /// state, so an absent name has none to check; reporting it absent is therefore
    /// reserved for a caller holding the tenant-wide (or cluster-wide) grant, which
    /// already covers every schedule the tenant can hold and lists them all. Any
    /// other caller receives <see cref="ScheduleDenied"/> for an absent name, the
    /// same denial a present schedule outside its grant produces.
    /// </remarks>
    private async Task<(ILatticeBackupSetSchedulerGrain Grain, BackupSetScheduleStatus? Status, string? Prefix)> AuthorizeExistingScheduleAsync(
        string name,
        CancellationToken cancellationToken)
    {
        LatticeBackupSetScheduleRequest.ValidateName(name);
        var prefix = await ResolveTenantTreePrefixAsync(cancellationToken).ConfigureAwait(false);
        var grain = SetScheduleGrain(prefix, name);
        var status = await grain.GetStatusAsync().ConfigureAwait(false);
        var authorized = status is null
            ? await IsBackupAuthorizedAsync(WideScope(prefix), cancellationToken).ConfigureAwait(false)
            : await IsScheduleAuthorizedAsync(status, prefix, cancellationToken).ConfigureAwait(false);
        if (!authorized)
        {
            throw ScheduleDenied(name);
        }

        return (grain, status, prefix);
    }

    /// <summary>
    /// The single denial a caller without the grant receives for a schedule name,
    /// whether or not a schedule has it. It names only the caller-supplied name, so
    /// it discloses neither the schedule's existence nor the trees it captures.
    /// </summary>
    private static LatticeAuthorizationDeniedException ScheduleDenied(string name) =>
        new($"Access denied: the caller is not authorized over backup-set schedule '{name}', or no such schedule exists.");

    /// <summary>
    /// Authorizes the caller over the backup <paramref name="backupId"/> names,
    /// given its looked-up <paramref name="manifest"/>, returning the manifest when
    /// the caller may act on it and <see langword="null"/> when the backup must be
    /// reported absent.
    /// </summary>
    /// <remarks>
    /// Backup ids are content addresses, so they can be predicted, and the catalog
    /// is shared by every tenant. Authorizing only a present manifest therefore made
    /// every per-id verb an existence oracle: an absent id answered null, false or
    /// <see cref="KeyNotFoundException"/>, and a present one outside the caller's
    /// grant answered a denial that also named the backup's tree. The answer now
    /// depends only on whether the caller is authorized over the backup. A caller
    /// that is not receives <see cref="BackupDenied"/> whether or not the backup
    /// exists, unless it holds the tenant-wide (or cluster-wide) grant, which covers
    /// every backup its tenant can hold and lists them all; that caller is told the
    /// backup is absent, whether it is truly absent or held outside its grant, such
    /// as by another tenant.
    /// </remarks>
    private async ValueTask<BackupManifest?> AuthorizeBackupIdAsync(
        string backupId,
        BackupManifest? manifest,
        CancellationToken cancellationToken)
    {
        // Manifest-derived scope: already effective, never re-composed.
        if (manifest is not null
            && await IsBackupAuthorizedAsync(manifest.Scope, cancellationToken).ConfigureAwait(false))
        {
            return manifest;
        }

        var prefix = await ResolveTenantTreePrefixAsync(cancellationToken).ConfigureAwait(false);
        if (await IsBackupAuthorizedAsync(WideScope(prefix), cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        throw BackupDenied(backupId);
    }

    /// <summary>
    /// The single denial a caller without the grant receives for a backup id,
    /// whether or not a backup has it. It names only the caller-supplied id, so it
    /// discloses neither the backup's existence nor the tree it captured.
    /// </summary>
    private static LatticeAuthorizationDeniedException BackupDenied(string backupId) =>
        new($"Access denied: the caller is not authorized over backup '{backupId}', or no such backup exists.");

    private async ValueTask<bool> IsScheduleAuthorizedAsync(
        BackupSetScheduleStatus status, string? prefix, CancellationToken cancellationToken)
    {
        foreach (var scope in AuthorizationScopes(status, prefix))
        {
            if (!await IsBackupAuthorizedAsync(scope, cancellationToken).ConfigureAwait(false))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// The scopes a caller must be authorized over to act on a schedule: every
    /// scope it captures, the tenant-wide (or cluster-wide) scope when it
    /// re-resolves its trees, and every member of every set it retains - which can
    /// name trees an earlier registration captured and the current one does not,
    /// and which retention or removal may delete. Read back from the schedule's own
    /// state, which holds effective ids, so none is re-composed; each tree is
    /// yielded once.
    /// </summary>
    private static IEnumerable<BackupScopeSelector> AuthorizationScopes(BackupSetScheduleStatus status, string? prefix)
    {
        if (status.Request.IncludeNewTrees)
        {
            yield return WideScope(prefix);
        }

        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var scope in status.MemberScopes)
        {
            if (seen.Add(scope.TreeId))
            {
                yield return scope;
            }
        }

        foreach (var set in status.RetainedSets)
        {
            foreach (var member in set.Members)
            {
                if (seen.Add(member.TreeId))
                {
                    yield return member.Scope;
                }
            }
        }
    }

    private static BackupScopeSelector WideScope(string? prefix) =>
        BackupScopeSelector.WholeTree(prefix is null ? ClusterWideSentinel : prefix + TenantWideSentinelSuffix);

    private ILatticeBackupSetSchedulerGrain SetScheduleGrain(string? prefix, string name) =>
        _grainFactory.GetGrain<ILatticeBackupSetSchedulerGrain>(BackupSetScheduleKey.For((prefix ?? string.Empty) + name));

    /// <summary>
    /// The caller's tenant namespace prefix (<c>t/{tenant}/</c>), or <see langword="null"/>
    /// for the default tenant, whose trees and schedules carry no prefix.
    /// </summary>
    private async ValueTask<string?> ResolveTenantTreePrefixAsync(CancellationToken cancellationToken)
    {
        var tenant = await ResolveActiveTenantAsync(cancellationToken).ConfigureAwait(false);
        return tenant.IsDefault ? null : LatticeTenantTrees.ComposePrefix(tenant);
    }

    private static bool IsInTenant(string effectiveName, string? prefix) =>
        prefix is null
            ? !LatticeTenantTrees.IsTenantScoped(effectiveName)
            : effectiveName.StartsWith(prefix, StringComparison.Ordinal)
                && effectiveName.IndexOf('/', prefix.Length) < 0;
}
