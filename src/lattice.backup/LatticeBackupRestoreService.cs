using System.Security.Cryptography;
using System.Text;
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Serialization;
using Orleans.Lattice.Operations;

namespace Orleans.Lattice.Backup;

/// <summary>
/// The default <see cref="ILatticeBackupRestoreService"/>. Reads the manifest
/// chain landed by the capture engine and sink, validates every artifact against
/// its recorded content digest (the trust boundary, since the sink neither signs
/// nor encrypts), then replays the decoded raw entries through the core
/// HLC-preserving merge / bulk-load shard seams so each entry's
/// hybrid-logical-clock, version vector, origin cluster id, expiry, and tombstone
/// flag are installed verbatim. In-place restore takes the bottom-up
/// <see cref="IShardRootGrain.BulkLoadRawAsync"/> fast path into a fresh tree and
/// the last-writer-wins <see cref="IShardRootGrain.MergeManyAsync"/> convergence
/// path into an existing one; shadow-cutover builds a fresh shadow tree and swaps
/// the registry alias. All shard writes run under a system-origin scope so they
/// pass the internal-origin guard, and the restore is authorized fail-closed
/// before anything is touched - on <b>both</b> of its identifiers: the
/// <c>Restore</c> capability over the tree being written into, and, whenever the
/// restore retargets onto a different tree, the <c>Backup</c> capability over the
/// tree each manifest in the chain was captured from.
/// </summary>
internal sealed partial class LatticeBackupRestoreService(
    IGrainFactory grainFactory,
    ILatticeBackupSink sink,
    ILatticeBackupCatalogStore catalog,
    BackupAccessAuthorizer authorizer,
    Serializer serializer,
    ITagIndexReconcileTrigger tagIndexReconcileTrigger,
    IServiceProvider serviceProvider,
    ILatticeBackupTenantScope tenantScope,
    ILogger<LatticeBackupRestoreService> logger)
    : ILatticeBackupRestoreService, ILatticeCoordinatedRestoreEngine
{
    /// <summary>
    /// Upper bound on the capacity hint given to a per-shard merge batch. The
    /// batch is flushed at <c>applyBatchSize</c> entries, so that is an exact
    /// bound on its final size and the ideal hint - but the value is caller
    /// configured, so it is capped here rather than trusted to size an
    /// allocation. Above the cap the dictionary simply grows as before.
    /// </summary>
    private const int MergeBatchPresizeLimit = 4096;

    /// <inheritdoc />
    public async Task<LatticeRestoreResult> RestoreAsync(
        LatticeRestoreRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        var stopwatch = Stopwatch.StartNew();
        var phase = LatticeBackupMetrics.PhaseRead;
        try
        {
            // Read the manifest, resolve the effective restore scope (the requested
            // sub-scope retargeted to the target tree, or the whole captured scope)
            // and run fail-closed authorization with the real caller identity, before
            // any system-origin scope is entered. Two identifiers are in play whenever
            // the restore retargets: the tree written to, and the tree the manifest
            // was captured from. An absent backup and an unauthorized one are refused
            // identically (see ResolveAuthorizedRestoreAsync).
            //
            // This runs BEFORE the coordinated-restore dispatch below, and the
            // ordering is load-bearing rather than incidental. The dispatcher
            // returns the saga's own result for a replicated target, so a gate
            // placed after it is unreachable on exactly the path that fans work out
            // across the fleet - probing admission, fencing peers and running the
            // cross-cluster coordinator on the caller's behalf, all before any
            // participant reaches its own check. Do not move the dispatch above
            // this call.
            var (target, targetTreeId, effectiveScope) = await ResolveAuthorizedRestoreAsync(
                request, authorizeCapturedSource: true, rejectReservedTarget: true, cancellationToken)
                .ConfigureAwait(false);
            var (rangeStart, rangeEnd) = BackupScopeRange.Resolve(effectiveScope);

            // Coordinated-restore dispatch: when the target tree is replicated the
            // saga dispatcher promotes this restore to an all-or-nothing coordinated
            // restore across the target's current peer set and returns the local
            // result. The default no-op dispatcher (single-cluster hosts) always
            // declines, so the local path below is unchanged. The decision is a
            // function of the target tree now, not of the backup's origin. The
            // dispatcher is resolved lazily to break the construction-time cycle
            // (the dispatcher and the restore participant both consult this engine).
            var dispatcher = (IRestoreSagaDispatcher)serviceProvider.GetService(typeof(IRestoreSagaDispatcher))!;
            var coordinated = await dispatcher.TryDispatchAsync(request, cancellationToken).ConfigureAwait(false);
            if (coordinated is not null)
            {
                return coordinated;
            }

            // Read the base chain (base-first) and validate every artifact up front.
            var chain = await BuildChainAsync(target, cancellationToken).ConfigureAwait(false);

            // A chain member carries its own captured scope. The capture path makes
            // an increment inherit its base's scope, but the sink is a trust
            // boundary, so every distinct source tree in the chain is gated rather
            // than inferred from the tip.
            await AuthorizeCapturedSourcesConcealedAsync(
                request.BackupId, chain, effectiveScope, targetTreeId, cancellationToken).ConfigureAwait(false);

            phase = LatticeBackupMetrics.PhaseVerify;
            var progress = LatticeOperationProgress.Current;
            if (progress is not null)
            {
                await progress.ReportAsync(
                    BackupOperationPhases.Validating, 0, chain.Count, BackupOperationUnits.Manifests).ConfigureAwait(false);
            }

            var validated = 0;
            var missing = new MissingChanges(rangeStart, rangeEnd);
            foreach (var manifest in chain)
            {
                await ValidateManifestAsync(manifest, missing, cancellationToken).ConfigureAwait(false);
                validated++;
                if (progress is not null)
                {
                    await progress.ReportAsync(
                        BackupOperationPhases.Validating, validated, chain.Count, BackupOperationUnits.Manifests)
                        .ConfigureAwait(false);
                }
            }

            var operationId = request.OperationId ?? DeriveOperationId(request, targetTreeId, effectiveScope);
            var chainIds = chain.Select(m => m.Id).ToArray();

            // Open a per-record admission controller when a tenancy add-on is
            // active, resolving the tenant's quota once. It is null on the
            // tenancy-off path, so the apply loops pay only a null check per record.
            var admission = tenantScope.IsActive
                ? await tenantScope.BeginRestoreAsync(targetTreeId, cancellationToken).ConfigureAwait(false)
                : null;

            phase = LatticeBackupMetrics.PhaseMerge;
            long entriesApplied;
            if (request.Mode == LatticeRestoreMode.ShadowCutover)
            {
                var (shadowTreeId, previousPhysical, applied) = await RestoreShadowCutoverAsync(
                    targetTreeId, chain, rangeStart, rangeEnd, operationId, request.ApplyBatchSize, admission, cancellationToken)
                    .ConfigureAwait(false);

                logger.LogInformation(
                    "Restored backup {BackupId} into tree {TreeId} via shadow-cutover to {ShadowTreeId} "
                    + "({EntryCount} entries); previous physical tree {PreviousTreeId} retained for revert.",
                    request.BackupId, targetTreeId, shadowTreeId, applied, previousPhysical);

                WarnOfMissingChanges(request.BackupId, targetTreeId, missing);
                LatticeBackupMetrics.RecordRestoreSuccess(stopwatch.Elapsed.TotalMilliseconds, applied);
                return new LatticeRestoreResult(
                    request.BackupId, targetTreeId, request.Mode, operationId, chainIds, applied,
                    shadowPhysicalTreeId: shadowTreeId, previousPhysicalTreeId: previousPhysical,
                    deadLetteredCrossTenant: admission?.DeadLetteredCrossTenant ?? 0,
                    deadLetteredOverQuota: admission?.DeadLetteredOverQuota ?? 0)
                {
                    KeysWithMissingChanges = missing.Count,
                };
            }

            entriesApplied = await RestoreInPlaceAsync(
                targetTreeId, chain, effectiveScope, rangeStart, rangeEnd, operationId, request.ApplyBatchSize, admission, cancellationToken)
                .ConfigureAwait(false);

            logger.LogInformation(
                "Restored backup {BackupId} into tree {TreeId} in place ({EntryCount} entries, chain length {ChainLength}).",
                request.BackupId, targetTreeId, entriesApplied, chain.Count);

            WarnOfMissingChanges(request.BackupId, targetTreeId, missing);
            LatticeBackupMetrics.RecordRestoreSuccess(stopwatch.Elapsed.TotalMilliseconds, entriesApplied);
            return new LatticeRestoreResult(
                request.BackupId, targetTreeId, request.Mode, operationId, chainIds, entriesApplied,
                deadLetteredCrossTenant: admission?.DeadLetteredCrossTenant ?? 0,
                deadLetteredOverQuota: admission?.DeadLetteredOverQuota ?? 0)
            {
                KeysWithMissingChanges = missing.Count,
            };
        }
        catch (Exception ex) when (LatticeBackupMetrics.EmitRestoreFailure(phase, ex))
        {
            // The filter records the failure metric and returns false, so this
            // catch never runs and the original exception propagates unchanged.
            throw;
        }
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<LatticeRestoreResult>> RestoreSetAsync(
        string setId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(setId);

        // Expand the set into its member trees FIRST, so every member's target can
        // be authorized before anything is dispatched. The set read seam and the
        // dispatcher are resolved lazily to break the construction-time cycle (the
        // dispatcher consults this engine).
        var resolver = (ILatticeBackupSetResolver)serviceProvider.GetService(typeof(ILatticeBackupSetResolver))!;
        var members = await resolver.ResolveMembersAsync(setId, cancellationToken).ConfigureAwait(false);

        // Fail-closed authorization over every member target, before the coordinated
        // dispatch below. The same ordering rule as RestoreAsync: the dispatcher
        // returns the saga's own results for a set with any replicated member, so a
        // gate reached only through the per-member local RestoreAsync calls is
        // unreachable on exactly the path that fans the set out across the fleet.
        // An unresolved set authorizes nothing and falls through to the diagnostic
        // below, which the dispatcher also declines. A refusal names the set rather
        // than the member tree, which a caller without cluster-wide backup authority
        // would otherwise learn from the gate's own denial.
        foreach (var member in members)
        {
            try
            {
                await authorizer
                    .AuthorizeRestoreAsync(BackupScopeSelector.WholeTree(member.TreeId), cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is LatticeAuthorizationDeniedException or LatticeBackupTenantIsolationException)
            {
                if (await HoldsClusterWideBackupGrantAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw;
                }

                throw SetDenied(setId);
            }
        }

        // An empty resolution is refused before the dispatcher for a caller that
        // could not enumerate the catalog, so the "no such set" and single-tree-set
        // diagnostics never answer an existence question for it.
        if (members.Count == 0
            && !await HoldsClusterWideBackupGrantAsync(cancellationToken).ConfigureAwait(false))
        {
            throw SetDenied(setId);
        }

        // Coordinated set dispatch: when any member tree is replicated the saga
        // dispatcher promotes the whole set to a single all-or-nothing coordinated
        // restore across the union of the replicated members' peer sets and returns
        // this cluster's per-member results. The default no-op dispatcher (single
        // cluster) declines, so the local per-member path below runs.
        var dispatcher = (IRestoreSagaDispatcher)serviceProvider.GetService(typeof(IRestoreSagaDispatcher))!;
        var coordinated = await dispatcher
            .TryDispatchSetAsync(setId, LatticeRestoreMode.ShadowCutover, cancellationToken)
            .ConfigureAwait(false);
        if (coordinated is not null)
        {
            return coordinated;
        }

        // Local (no member replicated, or single-cluster) path: restore each member
        // tree via shadow-cutover. Each per-member RestoreAsync re-consults the
        // dispatcher, which declines for an unreplicated member, so this stays a
        // plain local multi-tree restore.
        if (members.Count == 0)
        {
            throw await BuildUnresolvedSetExceptionAsync(setId, cancellationToken).ConfigureAwait(false);
        }

        var results = new List<LatticeRestoreResult>(members.Count);
        foreach (var member in members)
        {
            results.Add(await RestoreAsync(
                new LatticeRestoreRequest(
                    backupId: member.BackupId,
                    targetTreeId: member.TreeId,
                    scope: null,
                    mode: LatticeRestoreMode.ShadowCutover),
                cancellationToken).ConfigureAwait(false));
        }

        return results;
    }

    /// <summary>
    /// Builds the failure for a set id that resolved to no member trees,
    /// distinguishing the two causes a caller can act on differently. A set id is
    /// minted only for a set of two or more trees, because membership is durable
    /// only as the per-member <see cref="BackupManifest.SetId"/> stamp and a
    /// single-member set is deliberately left unstamped; an id persisted from a
    /// build that minted one anyway therefore names a plain backup that is
    /// restorable, just not as a set. That case is recognised by re-deriving the
    /// single-member content address of each catalogued backup id and matching it
    /// against the supplied id, so the caller is handed the exact backup id to
    /// pass to <see cref="RestoreAsync"/> rather than being told the set does not
    /// exist. The catalog walk runs only on this failure path, which throws
    /// either way.
    /// </summary>
    private async Task<ArgumentException> BuildUnresolvedSetExceptionAsync(
        string setId, CancellationToken cancellationToken)
    {
        var singleMemberBackupId = await TryResolveSingleMemberSetAsync(setId, cancellationToken)
            .ConfigureAwait(false);
        if (singleMemberBackupId is not null)
        {
            return new ArgumentException(
                $"Backup set id '{setId}' resolved to no member trees because it names a single-tree set, which "
                + "is captured as a plain backup and is deliberately never stamped as a set member, so it is not "
                + "restorable as a set. Restore it as an ordinary backup instead: RestoreAsync(backupId: "
                + $"'{singleMemberBackupId}'). A single-scope CaptureSetAsync reports a null SetId for this "
                + "reason, so no newly-captured set can produce this id.",
                nameof(setId));
        }

        return new ArgumentException(
            $"No backup set with id '{setId}' exists in the catalog: no catalogued manifest carries it as a set "
            + "stamp, and it is not the id of a single-tree set either. A set id is returned only for a set "
            + "spanning two or more trees; a single-scope capture returns a null SetId and is restored with "
            + "RestoreAsync(backupId).",
            nameof(setId));
    }

    /// <summary>
    /// Reverse-resolves a set id against the single-member content address of every
    /// catalogued backup, returning the backup id that would have produced it, or
    /// <c>null</c> when the id names no single-tree set.
    /// </summary>
    private async Task<string?> TryResolveSingleMemberSetAsync(
        string setId, CancellationToken cancellationToken)
    {
        var candidate = new string[1];
        await foreach (var manifest in catalog.ListAsync(cancellationToken).ConfigureAwait(false))
        {
            candidate[0] = manifest.Id;
            if (string.Equals(BackupSetIdentity.Compute(candidate), setId, StringComparison.OrdinalIgnoreCase))
            {
                // The hint discloses a backup id, so it is offered only to a caller
                // that may read that backup.
                return await IsAuthorizedAsync(LatticeOperation.Backup, manifest.Scope, cancellationToken)
                    .ConfigureAwait(false)
                    ? manifest.Id
                    : null;
            }
        }

        return null;
    }

    /// <inheritdoc />
    public async Task RevertRestoreAsync(
        LatticeRestoreResult restore,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(restore);
        if (restore.Mode != LatticeRestoreMode.ShadowCutover || restore.PreviousPhysicalTreeId is null)
        {
            throw new ArgumentException(
                "Only a shadow-cutover restore result can be reverted.", nameof(restore));
        }

        var scope = BackupScopeSelector.WholeTree(restore.TargetTreeId);
        await authorizer.AuthorizeRestoreAsync(scope, cancellationToken).ConfigureAwait(false);

        var registry = grainFactory.GetLatticeRegistry();

        // Authorization above gates the TARGET tree, but the alias swap below is
        // driven by the physical tree ids carried on the caller-supplied result.
        // Both are re-validated against server-derived registry provenance, at
        // this seam every facade funnels through, so a caller authorized to
        // restore one tree cannot point that tree's alias at a physical tree it
        // does not own - which would then serve every subsequent read and write
        // under the authorized tree's own policy.
        await AssertPhysicalBelongsToTargetAsync(
            registry, restore.PreviousPhysicalTreeId, restore.TargetTreeId,
            nameof(restore.PreviousPhysicalTreeId), cancellationToken).ConfigureAwait(false);
        if (!string.IsNullOrEmpty(restore.ShadowPhysicalTreeId))
        {
            await AssertPhysicalBelongsToTargetAsync(
                registry, restore.ShadowPhysicalTreeId, restore.TargetTreeId,
                nameof(restore.ShadowPhysicalTreeId), cancellationToken).ConfigureAwait(false);
        }

        ITreeDeletionGrain revertDeletion;
        var revertOperationId = $"{restore.OperationId}:revert";
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var current = await AliasCutoverShardMaps.ValidateRevertBindingAsync(
                registry, restore.TargetTreeId, restore.ShadowPhysicalTreeId, restore.PreviousPhysicalTreeId)
                .ConfigureAwait(false);

            // A restore made final, or whose previous copy has been retired, can
            // never be reverted (issue #6103). Checked before the reservation, for a
            // refusal that changes nothing, and again under it, because a
            // retirement pass holds the same reservation while it retires a copy.
            await ThrowIfRevertUnreachableAsync(registry, restore, current).ConfigureAwait(false);
            revertDeletion = grainFactory.GetGrain<ITreeDeletionGrain>(restore.TargetTreeId);
            await BeginAliasChangeYieldingToRetirementAsync(revertDeletion, revertOperationId, cancellationToken)
                .ConfigureAwait(false);
        }

        // Every step from here runs under the reservation, which is released however
        // the revert ends (issue #6547): a step failing after the alias swap used to
        // leak it, refusing every later lifecycle operation on the tree for good.
        try
        {
            await RevertUnderReservationAsync(restore, registry, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                await revertDeletion.EndAliasChangeAsync(revertOperationId).ConfigureAwait(false);
            }
        }

        // The reverted restore's shadow is now reachable by no revert, so it is
        // retired, gradually and in the background (issue #6103).
        await ScheduleCopyRetirementAsync(restore.TargetTreeId, cancellationToken).ConfigureAwait(false);
    }

    private async Task RevertUnderReservationAsync(
        LatticeRestoreResult restore,
        ILatticeRegistry registry,
        CancellationToken cancellationToken)
    {
        var previousPhysicalTreeId = restore.PreviousPhysicalTreeId!;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await ThrowIfRevertUnreachableAsync(
                registry, restore, await registry.ResolveAsync(restore.TargetTreeId).ConfigureAwait(false))
                .ConfigureAwait(false);

            // Carry the previous tree's map back with the alias, in one registry
            // write (#4250, #4336): the commit moved the shadow's map onto the
            // target and recorded the one it replaced on the shadow. Without this a
            // revert onto a tree whose map differs from the shadow's reads most of
            // its keys as absent, and a reader resolving between a separate map
            // write and alias write would pair one copy with the other's map.
            //
            // The lineage is re-stamped before the swap (#4537): a crash in between
            // leaves only a spurious re-stamp, never the reverted contents under
            // the cutover's lineage.
            if (await registry.GetEntryAsync(restore.TargetTreeId).ConfigureAwait(false) is { } revertingEntry)
            {
                await registry.UpdateAsync(restore.TargetTreeId, revertingEntry with { Lineage = Guid.NewGuid() })
                    .ConfigureAwait(false);
            }

            await AliasCutoverShardMaps.RevertAsync(
                grainFactory, restore.TargetTreeId, restore.ShadowPhysicalTreeId,
                previousPhysicalTreeId, cancellationToken).ConfigureAwait(false);

            if (!string.IsNullOrEmpty(restore.ShadowPhysicalTreeId)
                && !string.Equals(restore.ShadowPhysicalTreeId, previousPhysicalTreeId, StringComparison.Ordinal))
            {
                await AliasCutoverShardMaps.CompleteRevertAsync(grainFactory, restore.ShadowPhysicalTreeId)
                    .ConfigureAwait(false);
            }
        }

        // Invalidate the logical tree activation's cached routing so callers observe
        // the revert immediately.
        await grainFactory.GetGrain<ILattice>(restore.TargetTreeId)
            .GetRoutingAsync(forceRefresh: true, cancellationToken).ConfigureAwait(false);

        // Symmetric redirect fix-up. Clear the redirect the restore armed on the
        // (now-current-again) previous tree so it answers logical traffic
        // directly, and arm the shadow tree - which the alias just moved off -
        // to redirect logical-alias-routed traffic back onto the previous tree,
        // so a stale routing activation that cached the shadow alias self-heals
        // instead of serving the restored (now-reverted-away) snapshot. Both are
        // idempotent and best-effort relative to the alias swap that already
        // made the revert authoritative.
        //
        // The previous tree's redirect is released by logical tree, not by the
        // result's operation id (issue #6547): a coordinated restore arms it under
        // the engine-derived operation id, while a result resolved from the saga
        // registry carries the saga id, so a strict clear by operation id was
        // refused after the alias had already swapped back. Once the previous tree
        // is current again, no redirect of the target's logical traffic off it is
        // valid, whichever operation armed it.
        if (!string.Equals(previousPhysicalTreeId, restore.ShadowPhysicalTreeId, StringComparison.Ordinal))
        {
            await ReleaseRetainedTreeRedirectAsync(
                previousPhysicalTreeId, restore.TargetTreeId, cancellationToken).ConfigureAwait(false);

            if (!string.IsNullOrEmpty(restore.ShadowPhysicalTreeId)
                && !await IsPhysicalCopyRetiredAsync(restore.ShadowPhysicalTreeId).ConfigureAwait(false))
            {
                RoutingInfo shadowRouting;
                using (LatticeAccessGateContext.EnterSystemOrigin())
                {
                    shadowRouting = await ResolveRetainedRoutingAsync(
                        restore.ShadowPhysicalTreeId, cancellationToken).ConfigureAwait(false);
                }

                await MarkRetainedTreeRedirectAsync(
                    shadowRouting, previousPhysicalTreeId, restore.TargetTreeId,
                    $"{restore.OperationId}:revert", cancellationToken).ConfigureAwait(false);
            }
        }

        logger.LogInformation(
            "Reverted shadow-cutover restore of tree {TreeId} back to physical tree {PreviousTreeId}.",
            restore.TargetTreeId, previousPhysicalTreeId);
    }

    // ---- In-place restore ------------------------------------------------

    private async Task<long> RestoreInPlaceAsync(
        string targetTreeId,
        IReadOnlyList<BackupManifest> chain,
        BackupScopeSelector effectiveScope,
        string? rangeStart,
        string? rangeEnd,
        string operationId,
        int applyBatchSize,
        IBackupRestoreAdmission? admission,
        CancellationToken cancellationToken)
    {
        var registry = grainFactory.GetLatticeRegistry();
        var alreadyExists = await registry.ExistsAsync(targetTreeId).ConfigureAwait(false);

        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await registry.RegisterAsync(targetTreeId).ConfigureAwait(false);
        }

        var lattice = grainFactory.GetGrain<ILattice>(targetTreeId);
        RoutingInfo routing;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            // Forced (#4206): both apply paths below partition every record by this
            // map and send it straight to a shard root, so a map or alias the target's
            // stateless worker cached before a reshard or resize would land records
            // on shards the live map no longer routes them to.
            routing = await lattice.GetRoutingAsync(forceRefresh: true, cancellationToken).ConfigureAwait(false);
        }

        // Fast path: a brand-new (never registered) target restored from a single
        // full backup over its whole scope takes the bottom-up bulk-load. Any other
        // case takes the LWW merge path, which converges idempotently with whatever
        // data already lives in the target.
        var fastPath = !alreadyExists
            && chain.Count == 1
            && chain[0].Kind == BackupKind.Full
            && effectiveScope.Kind == BackupScopeKind.WholeTree;

        return fastPath
            ? await BulkLoadRawAsync(routing, chain, rangeStart, rangeEnd, operationId, admission, cancellationToken).ConfigureAwait(false)
            : await MergeApplyAsync(routing, chain, rangeStart, rangeEnd, applyBatchSize, admission, cancellationToken).ConfigureAwait(false);
    }

    // ---- Shadow-cutover restore -----------------------------------------

    private async Task<(string shadowTreeId, string previousPhysical, long applied)> RestoreShadowCutoverAsync(
        string targetTreeId,
        IReadOnlyList<BackupManifest> chain,
        string? rangeStart,
        string? rangeEnd,
        string operationId,
        int applyBatchSize,
        IBackupRestoreAdmission? admission,
        CancellationToken cancellationToken)
    {
        // The local (single-cluster) shadow-cutover path composes the same two
        // phases a coordinated restore drives separately: build the shadow, then
        // commit the atomic alias swap. There is no fence here because a
        // single-cluster restore has no peer that could re-advance the tree.
        var (shadowPhysical, previousPhysical, applied) = await BuildShadowCoreAsync(
            targetTreeId, chain, rangeStart, rangeEnd, operationId, applyBatchSize, admission, cancellationToken).ConfigureAwait(false);

        await CommitShadowCoreAsync(
            targetTreeId, shadowPhysical, previousPhysical, operationId, cancellationToken)
            .ConfigureAwait(false);

        return (shadowPhysical, previousPhysical, applied);
    }

    /// <summary>
    /// Builds the shadow physical tree from the chain into a fresh tree and
    /// records the previous physical tree id, <b>without</b> swapping the alias.
    /// Idempotent/resumable: the shard bulk-load is keyed by the deterministic
    /// operation id, so a re-run resumes rather than rebuilding from zero.
    /// </summary>
    private async Task<(string shadowPhysical, string previousPhysical, long applied)> BuildShadowCoreAsync(
        string targetTreeId,
        IReadOnlyList<BackupManifest> chain,
        string? rangeStart,
        string? rangeEnd,
        string operationId,
        int applyBatchSize,
        IBackupRestoreAdmission? admission,
        CancellationToken cancellationToken)
    {
        var shadowTreeId = ShadowTreeId(targetTreeId, operationId);
        var registry = grainFactory.GetLatticeRegistry();

        // Resolve the current physical tree before building so the restore is
        // revertible; the previous tree is left in place until it expires.
        string previousPhysical;
        RoutingInfo shadowRouting;
        Guid? shadowLineage;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            // Stamp the shadow tree with restore provenance so the state catalog
            // can classify it as a restore shadow (and group it under the logical
            // alias) from a first-class fact rather than its name. The reply names
            // the registration the build runs under, whose lineage every shard bulk
            // load carries (issue #5813).
            var (_, shadowEntry) = await registry.RegisterAndGetEntryAsync(
                shadowTreeId,
                new TreeRegistryEntry
                {
                    RestoreShadowOfTreeId = targetTreeId,
                    DerivedFrom = targetTreeId,
                }).ConfigureAwait(false);
            shadowLineage = shadowEntry?.Lineage;
            // Provenance precedes the reservation so orphan-shadow GC can
            // release it even if this host dies before the first data write.
            await BeginAliasChangeYieldingToRetirementAsync(
                grainFactory.GetGrain<ITreeDeletionGrain>(targetTreeId), shadowTreeId, cancellationToken)
                .ConfigureAwait(false);

            // The shadow id is derived from the request, so restoring the same
            // backup again after a revert reuses the shadow a retirement pass may
            // already have retired (issue #6103). Under the reservation nothing
            // retires it further; bring it back before building into it.
            await ReviveRetiredShadowAsync(shadowTreeId).ConfigureAwait(false);
            var targetEntry = await registry.GetEntryAsync(targetTreeId).ConfigureAwait(false);
            previousPhysical = targetEntry?.PhysicalTreeId ?? targetTreeId;
            shadowRouting = await grainFactory.GetGrain<ILattice>(shadowTreeId)
                .GetRoutingAsync(cancellationToken).ConfigureAwait(false);
            await ClearStaleShadowForwardAsync(targetTreeId, shadowTreeId, shadowRouting).ConfigureAwait(false);
        }

        // The shadow tree is always fresh, but freshness alone does not license the
        // bottom-up bulk-load: BulkLoadRawAsync requires globally ascending,
        // duplicate-free input per shard (it chunks the list into leaves and takes
        // each leaf separator from sortedEntries[i].Key). A multi-manifest chain
        // violates that precondition - StreamChainEntriesAsync yields base-first
        // then each increment, so the concatenation is non-monotonic at the
        // manifest boundary and repeats any key an increment rewrote, which would
        // produce non-increasing separators and a corrupt tree (mis-routed or lost
        // reads). Only a single full backup satisfies the precondition; any chain
        // with an increment takes the LWW merge path, which reconciles duplicate
        // keys by HLC and converges correctly into the empty shadow. This mirrors
        // the fast-path gate in RestoreInPlaceAsync.
        var applied = chain.Count == 1 && chain[0].Kind == BackupKind.Full
            ? await BulkLoadRawAsync(shadowRouting, chain, rangeStart, rangeEnd, operationId, admission, cancellationToken, shadowLineage)
                .ConfigureAwait(false)
            : await MergeApplyAsync(shadowRouting, chain, rangeStart, rangeEnd, applyBatchSize, admission, cancellationToken)
                .ConfigureAwait(false);

        return (shadowRouting.PhysicalTreeId, previousPhysical, applied);
    }

    /// <summary>
    /// Atomically swaps the target tree's alias to the built shadow physical tree,
    /// refreshes the logical tree routing, and converges any covering tag index.
    /// </summary>
    private async Task CommitShadowCoreAsync(
        string targetTreeId,
        string shadowPhysicalTreeId,
        string? previousPhysicalTreeId,
        string operationId,
        CancellationToken cancellationToken)
    {
        var registry = grainFactory.GetLatticeRegistry();
        RoutingInfo? retainedRouting = null;
        var armRedirect = !string.IsNullOrEmpty(previousPhysicalTreeId)
            && !string.Equals(previousPhysicalTreeId, shadowPhysicalTreeId, StringComparison.Ordinal);
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            var commitDeletion = grainFactory.GetGrain<ITreeDeletionGrain>(targetTreeId);
            await BeginAliasChangeYieldingToRetirementAsync(commitDeletion, shadowPhysicalTreeId, cancellationToken)
                .ConfigureAwait(false);

            // A shadow a revert moved the alias off may since have been retired
            // (issue #6103). Committing it would serve a copy whose shards refuse
            // every read, so it is refused; a fresh restore of the same backup
            // revives it before building into it.
            if (await IsPhysicalCopyRetiredAsync(shadowPhysicalTreeId).ConfigureAwait(false))
            {
                throw new InvalidOperationException(
                    $"Cannot commit restore shadow '{shadowPhysicalTreeId}' of tree '{targetTreeId}': it was "
                    + "retired after a revert made it unreachable. Run the restore again to rebuild it.");
            }

            // Carry the shadow's map onto the target before the swap (#4250). Routing
            // reads the map under the target's id, but the shadow was built by
            // routing under its own, so swapping only the alias would read most of
            // the restored keys as absent. The map the target addressed its
            // previous physical tree by is recorded on the shadow for a revert, and
            // is the authoritative description of that tree's shards: when the
            // target was already aliased, splits and reshards wrote it under the
            // target's id, never the previous tree's own. The prepare also reports
            // the physical tree the target resolved to before it moved the map
            // (from the entry it already reads, not a separate Resolve), so a
            // resumed commit can tell which physical tree the recorded map describes.
            var (replacedMap, replacedPhysical) = await AliasCutoverShardMaps.PrepareCutoverResolvingAsync(
                grainFactory, targetTreeId, shadowPhysicalTreeId, cancellationToken).ConfigureAwait(false);

            // Record which copy this restore's revert returns to, from the
            // registry's own projection rather than the caller's result, and when
            // it committed (issue #6103). Stamped before the swap, so a commit
            // resumed after it still knows the copy it replaced.
            var revertTarget = await StampRestoreRevertTargetAsync(
                registry, shadowPhysicalTreeId, replacedPhysical, previousPhysicalTreeId).ConfigureAwait(false);
            var describesPrevious = string.Equals(replacedPhysical, previousPhysicalTreeId, StringComparison.Ordinal)
                || string.Equals(replacedPhysical, shadowPhysicalTreeId, StringComparison.Ordinal);
            if (armRedirect && (replacedMap is null || !describesPrevious))
            {
                // Resolved before the swap: a never-aliased previous tree's id is the
                // target's own name, which the swap repoints at the shadow.
                retainedRouting = await ResolveRetainedRoutingAsync(previousPhysicalTreeId!, cancellationToken)
                    .ConfigureAwait(false);
            }

            // The alias and the shadow's map move in one registry write (#4336), so
            // no reader pairs the shadow with the previous tree's map or the
            // reverse. The map the swap replaced is the previous tree's final
            // layout: a split on it can no longer commit once the alias has moved.
            // The lineage is re-stamped first (#4537): a crash before the swap
            // leaves only a spurious re-stamp, never the restored contents under
            // the previous lineage.
            if (await registry.GetEntryAsync(targetTreeId).ConfigureAwait(false) is { } restoringEntry)
            {
                await registry.UpdateAsync(targetTreeId, restoringEntry with { Lineage = Guid.NewGuid() })
                    .ConfigureAwait(false);
            }

            var finalReplacedMap = await AliasCutoverShardMaps.SwapCutoverAsync(
                grainFactory, targetTreeId, shadowPhysicalTreeId, cancellationToken).ConfigureAwait(false);
            if (armRedirect && retainedRouting is null)
            {
                retainedRouting = new RoutingInfo(previousPhysicalTreeId!, finalReplacedMap ?? replacedMap!);
            }

            // Only one restore of a tree is revertible at a time: the one now cut
            // over. A restore whose shadow this cutover replaced is final from here
            // on, so the copy it would have reverted to is reachable by no revert
            // and is retired (issue #6103). After the swap, so a commit that fails
            // before it leaves the earlier restore revertible.
            if (revertTarget is not null)
            {
                await RestoreCopyRetirement.FinalizeShadowAsync(registry, targetTreeId, revertTarget).ConfigureAwait(false);
            }

            // A shadow committed again after a revert moved the alias off it still
            // carries the redirect that revert armed, back onto the copy it
            // returned to; left in place it would bounce every read of the restored
            // tree. Released now the alias resolves to the shadow. Idempotent, and
            // a no-op on a shadow no revert ever armed.
            var shadowRouting = await ResolveRetainedRoutingAsync(shadowPhysicalTreeId, cancellationToken)
                .ConfigureAwait(false);
            await AliasCutoverShardMaps.ReleaseRedirectsAsync(
                grainFactory, shadowPhysicalTreeId, shadowRouting.Map, targetTreeId, cancellationToken)
                .ConfigureAwait(false);
        }

        // Arm the retained (previous) physical tree to redirect logical-alias-
        // routed traffic onto the shadow tree. A shadow-cutover leaves the
        // previous tree in place for revert, so it keeps answering; without
        // this a stale StatelessWorker routing activation that still caches the
        // pre-cutover alias would serve pre-restore data forever (it never sees
        // a staleness signal to re-resolve). The redirect fires only for
        // logical-alias traffic - direct-physical access by the retained tree's
        // own id (revert / diagnostics) and internal maintenance keep reading
        // the frozen snapshot. Skipped in the degenerate case where the alias
        // already resolved to the shadow tree.
        if (retainedRouting is not null)
        {
            await MarkRetainedTreeRedirectAsync(
                retainedRouting, shadowPhysicalTreeId, targetTreeId, operationId, cancellationToken)
                .ConfigureAwait(false);
        }

        // Proactively invalidate the logical tree activation's cached alias / routing
        // so callers observe the cutover without waiting for a reactivation.
        await grainFactory.GetGrain<ILattice>(targetTreeId)
            .GetRoutingAsync(forceRefresh: true, cancellationToken).ConfigureAwait(false);

        // The subject tree's contents just reverted to the restored point-in-time.
        // Any tag index over it still reflects the pre-restore membership until the
        // next scheduled reconcile sweep, so converge every covering index now.
        // Best-effort: the trigger swallows its own failures and the scheduled sweep
        // remains the backstop, so a reconcile hiccup must not fail the restore.
        await tagIndexReconcileTrigger.TriggerForTreeAsync(targetTreeId, cancellationToken)
            .ConfigureAwait(false);
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await grainFactory.GetGrain<ITreeDeletionGrain>(targetTreeId)
                .EndAliasChangeAsync(shadowPhysicalTreeId).ConfigureAwait(false);
        }

        await ScheduleCopyRetirementAsync(targetTreeId, cancellationToken).ConfigureAwait(false);
    }

    // ---- Coordinated-restore engine seams (ILatticeCoordinatedRestoreEngine) --

    /// <inheritdoc />
    public async Task<RestoreAdmissionReport> ProbeAdmissionAsync(
        LatticeRestoreRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        // Fail-closed authorization, at the same scope BuildShadowAsync,
        // CommitShadowAsync and DeleteShadowAsync gate at. This was the one
        // ILatticeCoordinatedRestoreEngine seam with no check, and it is the one
        // that answers first: the report it returns names the tree a backup id
        // belongs to along with its materialisation cost and shard count, and the
        // dispatcher surfaces those in a caller-facing validation error. Ungated,
        // the restore entry point was a metadata-enumeration oracle over the whole
        // catalog for a caller holding nothing on the tree. An absent backup is
        // refused identically to an unauthorized one.
        var (target, targetTreeId, _) = await ResolveAuthorizedRestoreAsync(
            request, authorizeCapturedSource: false, rejectReservedTarget: false, cancellationToken)
            .ConfigureAwait(false);

        var chain = await BuildChainAsync(target, cancellationToken).ConfigureAwait(false);

        long totalBytes = 0;
        long totalChunks = 0;
        var sourceTreeIds = new List<string>(1);
        foreach (var manifest in chain)
        {
            foreach (var descriptor in manifest.ContentDescriptors)
            {
                totalBytes += descriptor.ByteLength;
                totalChunks += descriptor.ChunkCount;
            }

            if (!sourceTreeIds.Contains(manifest.Scope.TreeId, StringComparer.Ordinal))
            {
                sourceTreeIds.Add(manifest.Scope.TreeId);
            }
        }

        return new RestoreAdmissionReport(
            request.BackupId,
            targetTreeId,
            totalBytes,
            totalChunks,
            target.Topology.ShardCount,
            chain.Select(m => m.Id).ToArray())
        {
            SourceTreeIds = sourceTreeIds,
        };
    }

    /// <inheritdoc />
    public async Task<LatticeRestoreResult> BuildShadowAsync(
        LatticeRestoreRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.Mode != LatticeRestoreMode.ShadowCutover)
        {
            throw new ArgumentException(
                "The coordinated shadow build requires a shadow-cutover restore request.", nameof(request));
        }

        var (target, targetTreeId, effectiveScope) = await ResolveAuthorizedRestoreAsync(
            request, authorizeCapturedSource: true, rejectReservedTarget: true, cancellationToken)
            .ConfigureAwait(false);
        var (rangeStart, rangeEnd) = BackupScopeRange.Resolve(effectiveScope);

        var chain = await BuildChainAsync(target, cancellationToken).ConfigureAwait(false);
        await AuthorizeCapturedSourcesConcealedAsync(
            request.BackupId, chain, effectiveScope, targetTreeId, cancellationToken).ConfigureAwait(false);

        var missing = new MissingChanges(rangeStart, rangeEnd);
        foreach (var manifest in chain)
        {
            await ValidateManifestAsync(manifest, missing, cancellationToken).ConfigureAwait(false);
        }

        var operationId = request.OperationId ?? DeriveOperationId(request, targetTreeId, effectiveScope);
        var chainIds = chain.Select(m => m.Id).ToArray();

        var admission = tenantScope.IsActive
            ? await tenantScope.BeginRestoreAsync(targetTreeId, cancellationToken).ConfigureAwait(false)
            : null;

        var (shadowPhysical, previousPhysical, applied) = await BuildShadowCoreAsync(
            targetTreeId, chain, rangeStart, rangeEnd, operationId, request.ApplyBatchSize, admission, cancellationToken).ConfigureAwait(false);

        logger.LogInformation(
            "Built restore shadow for backup {BackupId} into tree {TreeId} ({EntryCount} entries) at shadow "
            + "physical tree {ShadowTreeId}; alias not yet swapped (previous physical {PreviousTreeId}).",
            request.BackupId, targetTreeId, applied, shadowPhysical, previousPhysical);
        WarnOfMissingChanges(request.BackupId, targetTreeId, missing);

        return new LatticeRestoreResult(
            request.BackupId, targetTreeId, LatticeRestoreMode.ShadowCutover, operationId, chainIds, applied,
            shadowPhysicalTreeId: shadowPhysical, previousPhysicalTreeId: previousPhysical,
            deadLetteredCrossTenant: admission?.DeadLetteredCrossTenant ?? 0,
            deadLetteredOverQuota: admission?.DeadLetteredOverQuota ?? 0)
        {
            KeysWithMissingChanges = missing.Count,
        };
    }

    private void WarnOfMissingChanges(string backupId, string targetTreeId, MissingChanges missing)
    {
        if (missing.Count == 0) return;
        logger.LogWarning(
            "The restore of backup {BackupId} into tree {TreeId} is incomplete: at least {KeyCount} counters, sets or maps lack "
            + "changes, because the increments of this backup do not hold them (issue #7106). Each has the value of the "
            + "last full backup below them, or is absent if that one did not have it.",
            backupId, targetTreeId, missing.Count);
    }

    /// <inheritdoc />
    public async Task CommitShadowAsync(
        LatticeRestoreResult shadow,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(shadow);
        if (shadow.Mode != LatticeRestoreMode.ShadowCutover || shadow.ShadowPhysicalTreeId is null)
        {
            throw new ArgumentException(
                "Only a shadow-cutover build result can be committed.", nameof(shadow));
        }

        var scope = BackupScopeSelector.WholeTree(shadow.TargetTreeId);
        await authorizer.AuthorizeRestoreAsync(scope, cancellationToken).ConfigureAwait(false);

        // As on the revert path: the commit swaps the target's alias onto the
        // physical tree named by the caller-supplied result, so that id is an
        // assertion to check against registry provenance, never a fact to act
        // on. A genuine build always passes - BuildShadowCoreAsync stamps the
        // shadow it registers with this very target.
        var commitRegistry = grainFactory.GetLatticeRegistry();
        await AssertPhysicalBelongsToTargetAsync(
            commitRegistry, shadow.ShadowPhysicalTreeId, shadow.TargetTreeId,
            nameof(shadow.ShadowPhysicalTreeId), cancellationToken).ConfigureAwait(false);
        if (!string.IsNullOrEmpty(shadow.PreviousPhysicalTreeId))
        {
            await AssertPhysicalBelongsToTargetAsync(
                commitRegistry, shadow.PreviousPhysicalTreeId, shadow.TargetTreeId,
                nameof(shadow.PreviousPhysicalTreeId), cancellationToken).ConfigureAwait(false);
        }

        await CommitShadowCoreAsync(
            shadow.TargetTreeId, shadow.ShadowPhysicalTreeId,
            shadow.PreviousPhysicalTreeId, shadow.OperationId, cancellationToken)
            .ConfigureAwait(false);

        logger.LogInformation(
            "Committed restore shadow of tree {TreeId} to physical tree {ShadowTreeId}.",
            shadow.TargetTreeId, shadow.ShadowPhysicalTreeId);
    }

    /// <inheritdoc />
    public async Task DeleteShadowAsync(
        string shadowPhysicalTreeId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(shadowPhysicalTreeId);

        var registry = grainFactory.GetLatticeRegistry();
        TreeRegistryEntry? shadowEntry;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            shadowEntry = await registry.GetEntryAsync(shadowPhysicalTreeId).ConfigureAwait(false);
        }

        if (shadowEntry is null)
        {
            // Idempotent: a shadow that was never built, or already GC'd, is a no-op.
            return;
        }

        // Deleting a shadow purges every one of its shards, so it is a
        // destructive verb and needs the same authority as restoring the tree
        // the shadow was built for. The owning tree is taken from the shadow's
        // own registry provenance - never from the caller-supplied id - so this
        // seam can only ever destroy a tree the engine itself stamped as a
        // restore shadow, and only for a caller authorized over its owner.
        if (shadowEntry.RestoreShadowOfTreeId is not { } shadowOfTreeId)
        {
            throw new LatticeRestoreValidationException(
                $"Tree '{shadowPhysicalTreeId}' is not a restore shadow, so it cannot be deleted through the "
                + "coordinated-restore garbage-collection seam.");
        }

        await authorizer.AuthorizeRestoreAsync(
            BackupScopeSelector.WholeTree(shadowOfTreeId), cancellationToken).ConfigureAwait(false);

        RoutingInfo routing;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await EnsureShadowNotInUseAsync(shadowOfTreeId, shadowPhysicalTreeId).ConfigureAwait(false);

            // Rotate the shadow's registration lineage before any shard is purged
            // (issue #5813). The purge fan-out below leaves every purged shard still
            // registered under the lineage the build stamped onto its bulk loads
            // until the unregister at the end, so a load whose restore gave up could
            // otherwise re-seed a purged shard in that window and be stranded by the
            // unregister. A restore resumed after this GC faults reads the rotated
            // lineage back from its registration and is admitted as before.
            await registry.UpdateAsync(shadowPhysicalTreeId, shadowEntry with { Lineage = Guid.NewGuid() })
                .ConfigureAwait(false);
            routing = await ResolveRetainedRoutingAsync(shadowPhysicalTreeId, cancellationToken).ConfigureAwait(false);
        }

        // Every physical shard of the shadow is purged. Each call targets a
        // DISTINCT shard root grain and destroys only that shard's own data, so no
        // two of them touch the same grain and none can observe another's effect;
        // the shadow is unreachable by the time this runs, so nothing observes a
        // partially-purged intermediate state either. The serial walk was paying
        // one round-trip latency per shard for a wave carrying no cross-shard
        // ordering constraint - and a shard count is a deployment-scale number, so
        // it is the corpus-sized fan-out shape that applies, holding the live call
        // set at the bound however wide the tree is.
        var shardIndices = routing.Map.GetPhysicalShardIndices();
        cancellationToken.ThrowIfCancellationRequested();
        if (shardIndices.Count == 1)
        {
            // Single-shard trees are the dominant shape and have nothing to
            // overlap: keep the direct await rather than building a wave list.
            await PurgeShadowShardAsync(shardIndices[0]).ConfigureAwait(false);
        }
        else if (shardIndices.Count > 1)
        {
            await BoundedFanOut.ForEachAsync(
                shardIndices,
                BoundedFanOut.DefaultWidth,
                PurgeShadowShardAsync).ConfigureAwait(false);
        }

        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            await grainFactory.GetGrain<ITreeDeletionGrain>(shadowOfTreeId)
                .EndAliasChangeAsync(shadowPhysicalTreeId).ConfigureAwait(false);
            await registry.UnregisterAsync(shadowPhysicalTreeId).ConfigureAwait(false);
        }

        logger.LogInformation("Garbage-collected orphan restore shadow physical tree {ShadowTreeId}.",
            shadowPhysicalTreeId);

        async Task PurgeShadowShardAsync(int shardIndex)
        {
            cancellationToken.ThrowIfCancellationRequested();
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                await grainFactory.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{shardIndex}")
                    .PurgeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Fail-closed ownership check for a physical tree id that arrived on a
    /// caller-supplied <see cref="LatticeRestoreResult"/>. A shadow-cutover
    /// commit or revert authorizes the <b>logical</b> target tree and then
    /// repoints that tree's registry alias at a <b>physical</b> tree named on the
    /// result, so the physical id is peer-supplied classification: it is
    /// re-resolved against authoritative local registry state here rather than
    /// trusted. Without it, a caller authorized to restore one tree could point
    /// that tree's alias at any other registered tree and then read and write the
    /// other tree's shards under their own tree's policy, because the data-plane
    /// access gate is bound to the logical tree id and never sees the alias.
    /// </summary>
    /// <remarks>
    /// Exactly four physical ids are accepted, each established from server-side
    /// state rather than from the request: the target itself (the un-aliased
    /// case a revert returns to), a tree the engine stamped
    /// <see cref="TreeRegistryEntry.RestoreShadowOfTreeId"/> for this same target
    /// when it built it, the target's current physical tree (honouring which
    /// is a no-op and so cannot move the target anywhere new), and the copy the
    /// target's current, not-yet-final restore shadow recorded in
    /// <see cref="TreeRegistryEntry.RestoreRevertPhysicalTreeId"/> at its cutover
    /// - the physical tree the alias held immediately before that restore,
    /// whatever built it. Anything else is ambiguous and therefore denied.
    /// </remarks>
    private async Task AssertPhysicalBelongsToTargetAsync(
        ILatticeRegistry registry,
        string physicalTreeId,
        string targetTreeId,
        string field,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (string.Equals(physicalTreeId, targetTreeId, StringComparison.Ordinal))
        {
            return;
        }

        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            // A shadow this engine built for the target is admitted on its own
            // provenance stamp, so the target's alias is read only when that
            // stamp does not decide it.
            var entry = await registry.GetEntryAsync(physicalTreeId).ConfigureAwait(false);
            if (string.Equals(entry?.RestoreShadowOfTreeId, targetTreeId, StringComparison.Ordinal))
            {
                return;
            }

            var current = await registry.ResolveAsync(targetTreeId).ConfigureAwait(false);
            if (string.Equals(current, physicalTreeId, StringComparison.Ordinal))
            {
                return;
            }

            // The copy the target's live, not-yet-final restore reverts to (#5586).
            // The commit recorded it on the shadow from the registry's own view of
            // the alias it replaced, before the swap, so whatever built that copy -
            // a resize, a schema remediation, an explicit alias or an earlier
            // restore - it is server-derived, never the caller's claim.
            if (!string.Equals(current, targetTreeId, StringComparison.Ordinal)
                && await registry.GetEntryAsync(current).ConfigureAwait(false) is
                {
                    RestoreFinal: false,
                } live
                && string.Equals(live.RestoreShadowOfTreeId, targetTreeId, StringComparison.Ordinal)
                && string.Equals(live.RestoreRevertPhysicalTreeId, physicalTreeId, StringComparison.Ordinal))
            {
                return;
            }
        }

        throw new LatticeRestoreValidationException(
            $"Physical tree '{physicalTreeId}' supplied as '{field}' is neither a restore shadow of tree "
            + $"'{targetTreeId}', that tree's current physical tree, nor the copy its current restore recorded "
            + "to revert to, so it cannot take part in a shadow-cutover commit or revert of it. A restore copy "
            + "retired after its restore became final is no longer registered, so a revert that needs it is "
            + "refused here.");
    }

    /// <inheritdoc />
    public string ResolveShadowTreeId(LatticeRestoreRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (string.IsNullOrEmpty(request.TargetTreeId))
        {
            throw new ArgumentException(
                "Resolving a shadow tree id requires an explicit target tree id.", nameof(request));
        }

        // A coordinated restore always targets an explicit whole tree (no sub-scope),
        // so the operation id derives purely from the request without reading the
        // captured manifest scope. This mirrors the derivation the shadow build uses.
        var effectiveScope = request.Scope is null
            ? BackupScopeSelector.WholeTree(request.TargetTreeId)
            : Retarget(request.Scope, request.TargetTreeId);
        var operationId = request.OperationId ?? DeriveOperationId(request, request.TargetTreeId, effectiveScope);
        return ShadowTreeId(request.TargetTreeId, operationId);
    }

    /// <summary>
    /// Arms every shard of the retained tree described by <paramref name="retainedRouting"/>
    /// to redirect logical-alias-routed traffic (addressed by
    /// <paramref name="logicalTreeId"/>) onto <paramref name="destinationPhysicalTreeId"/>,
    /// so a stale routing activation self-heals rather than serving the
    /// retained snapshot. Idempotent per <paramref name="operationId"/>.
    /// <para>
    /// The routing must be resolved by the caller <b>before</b> any alias swap
    /// that could move the retained tree's logical name onto a different
    /// physical tree: a never-aliased tree's retained physical id equals its
    /// logical name, so resolving it after the cutover would follow the alias to
    /// the destination tree and arm the wrong shards.
    /// </para>
    /// </summary>
    private async Task MarkRetainedTreeRedirectAsync(
        RoutingInfo retainedRouting,
        string destinationPhysicalTreeId,
        string logicalTreeId,
        string operationId,
        CancellationToken cancellationToken)
    {
        await FanOutRetainedRedirectStepAsync(
            retainedRouting.Map.GetPhysicalShardIndices(),
            shardIndex => grainFactory.GetGrain<IShardRootGrain>($"{retainedRouting.PhysicalTreeId}/{shardIndex}")
                .MarkRetainedRedirectAsync(destinationPhysicalTreeId, operationId, logicalTreeId),
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Upper bound on the shard roots a retained-redirect arm or clear writes at
    /// once. Each step is one shard-state storage write; an unbounded fan-out over
    /// every shard of a tree saturates the storage backend and pushes the writes past
    /// the Orleans response timeout, which failed a revert under load (issue #6381).
    /// </summary>
    internal const int RetainedRedirectFanOutDegree = 8;

    /// <summary>
    /// Attempts per shard for a retained-redirect step that fails with a plain
    /// <see cref="TimeoutException"/> (an Orleans response timeout), on top of the
    /// <see cref="ShardActivationRetry"/> envelope's own attempts.
    /// </summary>
    internal const int RetainedRedirectTimeoutAttempts = 3;

    private static readonly TimeSpan[] RetainedRedirectTimeoutBackoff =
    [
        TimeSpan.FromSeconds(2),
        TimeSpan.FromSeconds(4),
    ];

    /// <summary>
    /// Runs one retained-redirect step per shard with bounded concurrency
    /// (<see cref="RetainedRedirectFanOutDegree"/>), each inside
    /// <see cref="RunRetainedRedirectStepWithRetryAsync"/> (issue #6381).
    /// </summary>
    internal static Task FanOutRetainedRedirectStepAsync(
        IReadOnlyList<int> shardIndices,
        Func<int, Task> step,
        CancellationToken cancellationToken) =>
        Parallel.ForEachAsync(
            shardIndices,
            new ParallelOptions { MaxDegreeOfParallelism = RetainedRedirectFanOutDegree, CancellationToken = cancellationToken },
            async (shardIndex, ct) =>
                await RunRetainedRedirectStepWithRetryAsync(() => step(shardIndex), ct).ConfigureAwait(false));

    /// <summary>
    /// Runs one shard's retained-redirect arm or clear inside the
    /// <see cref="ShardActivationRetry"/> envelope under the system origin, and also
    /// retries a plain <see cref="TimeoutException"/>: a saturated storage backend can
    /// push the shard-state write past the Orleans response timeout, and both
    /// <see cref="IShardRootGrain.MarkRetainedRedirectAsync"/> and
    /// <see cref="IShardRootGrain.ClearRetainedRedirectAsync"/> are idempotent per
    /// operation id, so re-sending is safe (issue #6381).
    /// </summary>
    internal static async Task RunRetainedRedirectStepWithRetryAsync(Func<Task> step, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await ShardActivationRetry.RunAsync(
                    async () =>
                    {
                        using (LatticeAccessGateContext.EnterSystemOrigin())
                        {
                            await step().ConfigureAwait(false);
                        }
                    },
                    cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (TimeoutException ex) when (
                ex is not ShardActivationTimeoutException && attempt < RetainedRedirectTimeoutAttempts)
            {
                await Task.Delay(RetainedRedirectTimeoutBackoff[attempt - 1], cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Releases, on every shard of <paramref name="retainedPhysicalTreeId"/>, the
    /// retained redirect of <paramref name="logicalTreeId"/>'s traffic installed by
    /// <see cref="MarkRetainedTreeRedirectAsync"/>, whichever operation armed it.
    /// Used when that tree becomes current for <paramref name="logicalTreeId"/>
    /// again, where no redirect of that logical tree off it is valid. Idempotent;
    /// redirects of other logical trees are left in place.
    /// </summary>
    private async Task ReleaseRetainedTreeRedirectAsync(
        string retainedPhysicalTreeId,
        string logicalTreeId,
        CancellationToken cancellationToken)
    {
        RoutingInfo retainedRouting;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            retainedRouting = await ResolveRetainedRoutingAsync(retainedPhysicalTreeId, cancellationToken)
                .ConfigureAwait(false);
        }

        await FanOutRetainedRedirectStepAsync(
            retainedRouting.Map.GetPhysicalShardIndices(),
            shardIndex => grainFactory.GetGrain<IShardRootGrain>($"{retainedRouting.PhysicalTreeId}/{shardIndex}")
                .ReleaseRetainedRedirectAsync(logicalTreeId),
            cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Resolves the live routing of a physical tree a restore step retains,
    /// builds, reverts or discards, for a step that enumerates its shards to arm or
    /// clear redirects or to purge them. The caller supplies the system-origin scope.
    /// <para>
    /// Forced (#4206): the tree's stateless worker caches routing per activation and
    /// nothing on these lifecycle paths routes a key, so an unforced read would keep
    /// a map from before a reshard and skip the shards it added or name the ones it
    /// folded away. The physical id is then pinned to <paramref name="physicalTreeId"/>:
    /// on a never-aliased tree that id is also the logical name, and once a cutover
    /// has swapped the alias a forced resolve of that name would follow it to the
    /// destination, so a resumed step would act on the wrong tree. The map is read
    /// under the addressed id either way, so pinning keeps the retained tree's own
    /// map.
    /// </para>
    /// </summary>
    private async Task<RoutingInfo> ResolveRetainedRoutingAsync(
        string physicalTreeId,
        CancellationToken cancellationToken)
    {
        var routing = await grainFactory.GetGrain<ILattice>(physicalTreeId)
            .GetRoutingAsync(forceRefresh: true, cancellationToken).ConfigureAwait(false);
        return string.Equals(routing.PhysicalTreeId, physicalTreeId, StringComparison.Ordinal)
            ? routing
            : routing with { PhysicalTreeId = physicalTreeId };
    }

    // ---- Apply seams -----------------------------------------------------

    private async Task<long> BulkLoadRawAsync(
        RoutingInfo routing,
        IReadOnlyList<BackupManifest> chain,
        string? rangeStart,
        string? rangeEnd,
        string operationId,
        IBackupRestoreAdmission? admission,
        CancellationToken cancellationToken,
        Guid? registrationLineage = null)
    {
        // Entries stream in ascending key order within each manifest, so grouping
        // by shard preserves the per-shard ascending order BulkLoadRawAsync needs.
        // The grouping key is a physical shard index - a small dense domain, one
        // entry per shard root - so the accumulator is shard-indexed rather than
        // hashed: a restore streams every record in the backup through this loop,
        // and the prior form hashed that index twice per record (probe, then
        // store) into an unsized dictionary. ShardSlots keeps the hashed form as
        // a fallback for a hand-built map with a negative or pathologically
        // large physical index, so no input regresses.
        var perShard = new ShardSlots<List<LwwEntry>>(routing.Map.GetPhysicalShardIndices());
        long total = 0;

        // Tracked-operation progress (#4122). Every streamed record counts as one
        // applied unit, dead-lettered or not, so the count matches the chain total.
        var progress = LatticeOperationProgress.Current;
        long? streamTotal = null;
        long streamed = 0;
        if (progress is not null)
        {
            streamTotal = CountChainEntries(chain, rangeStart, rangeEnd);
            await progress.ReportAsync(
                BackupOperationPhases.Applying, 0, streamTotal, BackupOperationUnits.Entries).ConfigureAwait(false);
        }

        await foreach (var entry in StreamChainEntriesAsync(chain, rangeStart, rangeEnd, cancellationToken)
            .ConfigureAwait(false))
        {
            if (progress is not null)
            {
                await progress.ReportAsync(
                    BackupOperationPhases.Applying, ++streamed, streamTotal, BackupOperationUnits.Entries)
                    .ConfigureAwait(false);
            }

            // Per-record tenant admission: a record addressed outside the active
            // tenant's namespace or beyond its quota is dead-lettered (skipped),
            // never written. Null on the tenancy-off path (a single branch).
            if (admission is not null && admission.Admit(entry.Key) != BackupRestoreRecordDisposition.Admit)
            {
                continue;
            }

            var shardIndex = routing.Map.Resolve(entry.Key);
            var list = perShard.Get(shardIndex);
            if (list is null)
            {
                list = [];
                perShard.Set(shardIndex, list);
            }

            list.Add(entry);
            total++;
        }

        // Final drain. Every remaining bucket belongs to a DISTINCT physical shard
        // and is delivered to that shard's own root grain under its own operation
        // id, so no two of these calls touch the same grain and none can observe
        // another's effect. The per-shard ascending key order BulkLoadRawAsync
        // needs lives INSIDE each bucket and is untouched by the order the buckets
        // are dispatched in, so the serial walk was paying one round-trip latency
        // per shard to preserve an ordering that never existed between shards.
        var pending = DrainShardBuckets(perShard);
        cancellationToken.ThrowIfCancellationRequested();
        if (progress is not null)
        {
            await ReplayWithProgressAsync(routing, operationId, pending, progress, registrationLineage, cancellationToken).ConfigureAwait(false);
        }
        else if (pending.Count == 1)
        {
            // Single-shard trees are the dominant shape and have nothing to
            // overlap: keep the direct await rather than building a task array.
            var (onlyShard, onlyEntries) = pending[0];
            await BulkLoadShardAsync(routing, operationId, onlyShard, onlyEntries, registrationLineage, cancellationToken).ConfigureAwait(false);
        }
        else if (pending.Count > 1)
        {
            await BoundedFanOut.ForEachAsync(
                pending,
                BoundedFanOut.DefaultWidth,
                bucket => BulkLoadShardAsync(routing, operationId, bucket.ShardIndex, bucket.Bucket, registrationLineage, cancellationToken)).ConfigureAwait(false);
        }

        return total;
    }

    /// <summary>
    /// The tracked-operation form of the bulk-load drain: the same bounded fan-out,
    /// reporting one <see cref="BackupOperationPhases.Replaying"/> unit per shard
    /// as each completes.
    /// </summary>
    private async Task ReplayWithProgressAsync(
        RoutingInfo routing,
        string operationId,
        List<(int ShardIndex, List<LwwEntry> Bucket)> pending,
        ILatticeOperationProgress progress,
        Guid? registrationLineage,
        CancellationToken cancellationToken)
    {
        await progress.ReportAsync(
            BackupOperationPhases.Replaying, 0, pending.Count, BackupOperationUnits.Shards).ConfigureAwait(false);
        var replayed = 0;
        await BoundedFanOut.ForEachAsync(
            pending,
            BoundedFanOut.DefaultWidth,
            async bucket =>
            {
                await BulkLoadShardAsync(routing, operationId, bucket.ShardIndex, bucket.Bucket, registrationLineage, cancellationToken).ConfigureAwait(false);
                await progress.ReportAsync(
                    BackupOperationPhases.Replaying,
                    Interlocked.Increment(ref replayed),
                    pending.Count,
                    BackupOperationUnits.Shards).ConfigureAwait(false);
            }).ConfigureAwait(false);
    }

    /// <summary>
    /// Counts the entries a chain stream yields for a range: one per in-range key
    /// descriptor of every manifest, which is exactly what
    /// <see cref="StreamChainEntriesAsync"/> enumerates.
    /// </summary>
    private static long CountChainEntries(IReadOnlyList<BackupManifest> chain, string? rangeStart, string? rangeEnd)
    {
        long count = 0;
        foreach (var manifest in chain)
        {
            foreach (var descriptor in manifest.KeyDescriptors)
            {
                if (InRange(descriptor.Key, rangeStart, rangeEnd))
                {
                    count++;
                }
            }
        }

        return count;
    }

    /// <summary>
    /// Materialises the occupied <c>(shardIndex, bucket)</c> pairs of a shard-indexed
    /// accumulator so they can be dispatched as one bounded wave. The accumulator
    /// exposes only a struct enumerator, which a fan-out cannot re-walk per slot.
    /// </summary>
    private static List<(int ShardIndex, T Bucket)> DrainShardBuckets<T>(ShardSlots<T> perShard)
        where T : class
    {
        var pending = new List<(int, T)>(perShard.Count);
        foreach (var (shardIndex, bucket) in perShard)
        {
            pending.Add((shardIndex, bucket));
        }

        return pending;
    }

    private async Task BulkLoadShardAsync(
        RoutingInfo routing,
        string operationId,
        int shardIndex,
        List<LwwEntry> entries,
        Guid? registrationLineage,
        CancellationToken cancellationToken)
    {
        var shard = grainFactory.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{shardIndex}");
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            // A shadow build stamps the registration it runs under (issue #5813), so
            // a load still in flight after this restore gave up is refused by a
            // purged shard the registry has since re-created under another
            // registration of the same deterministic shadow id. The stamp covers the
            // whole completion wait, so a load it re-issues is stamped too.
            using var stamp = registrationLineage is { } lineage
                ? BulkWriteRegistrationLineage.Stamp(routing.PhysicalTreeId, lineage)
                : null;

            // A load that outruns the response timeout is waited for, not re-issued
            // behind itself (#5812).
            await ShardBulkLoadCompletion.BulkLoadRawAsync(
                shard, $"{operationId}-restore-{shardIndex}", entries, logger, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task<long> MergeApplyAsync(
        RoutingInfo routing,
        IReadOnlyList<BackupManifest> chain,
        string? rangeStart,
        string? rangeEnd,
        int applyBatchSize,
        IBackupRestoreAdmission? admission,
        CancellationToken cancellationToken)
    {
        // Same shard-indexed accumulator as the bulk-load path above: a merge
        // restore streams every record in the chain through this loop, so the
        // prior form's probe-then-store pair per record hashed the tiny dense
        // physical shard index twice per record. The per-shard batch dictionary
        // is presized to the flush threshold so it does not grow from empty
        // through the whole rehash chain on its way to applyBatchSize entries.
        var perShard = new ShardSlots<Dictionary<string, LwwValue<byte[]>>>(
            routing.Map.GetPhysicalShardIndices());
        var batchCapacity = Math.Clamp(applyBatchSize, 0, MergeBatchPresizeLimit);
        long total = 0;

        // Tracked-operation progress (#4122), as on the bulk-load path.
        var progress = LatticeOperationProgress.Current;
        long? streamTotal = null;
        long streamed = 0;
        if (progress is not null)
        {
            streamTotal = CountChainEntries(chain, rangeStart, rangeEnd);
            await progress.ReportAsync(
                BackupOperationPhases.Applying, 0, streamTotal, BackupOperationUnits.Entries).ConfigureAwait(false);
        }

        await foreach (var entry in StreamChainEntriesAsync(chain, rangeStart, rangeEnd, cancellationToken)
            .ConfigureAwait(false))
        {
            if (progress is not null)
            {
                await progress.ReportAsync(
                    BackupOperationPhases.Applying, ++streamed, streamTotal, BackupOperationUnits.Entries)
                    .ConfigureAwait(false);
            }

            // Per-record tenant admission: a record addressed outside the active
            // tenant's namespace or beyond its quota is dead-lettered (skipped),
            // never merged. Null on the tenancy-off path (a single branch).
            if (admission is not null && admission.Admit(entry.Key) != BackupRestoreRecordDisposition.Admit)
            {
                continue;
            }

            var shardIndex = routing.Map.Resolve(entry.Key);
            var batch = perShard.Get(shardIndex);
            if (batch is null)
            {
                batch = new Dictionary<string, LwwValue<byte[]>>(batchCapacity);
                perShard.Set(shardIndex, batch);
            }

            if (MissingChanges.IsMissing(entry)) continue;

            // The newest row counts, not the last: an increment holds the values of atomic batches after
            // the ordinary writes of the same page, although they can be older (issue #7105).
            var row = entry.ToLwwValue();
            batch[entry.Key] = batch.TryGetValue(entry.Key, out var other) ? LwwValue<byte[]>.Merge(other, row) : row;
            total++;

            if (batch.Count >= applyBatchSize)
            {
                await MergeShardBatchAsync(routing, shardIndex, batch, cancellationToken).ConfigureAwait(false);
                perShard.Set(shardIndex, new Dictionary<string, LwwValue<byte[]>>(batchCapacity));
            }
        }

        // Final drain, same argument as the bulk-load path: each remaining batch
        // belongs to a DISTINCT shard root grain, so the buckets are mutually
        // independent. Within a shard, order is still preserved - a mid-stream
        // flush for a shard always completes before this drain issues that shard's
        // trailing batch, because the flush is awaited inside the streaming loop
        // above - and MergeManyAsync is a CRDT merge, so it is commutative anyway.
        var pending = DrainShardBuckets(perShard);
        if (pending.Count == 1)
        {
            var (onlyShard, onlyBatch) = pending[0];
            if (onlyBatch.Count > 0)
            {
                await MergeShardBatchAsync(routing, onlyShard, onlyBatch, cancellationToken).ConfigureAwait(false);
            }
        }
        else if (pending.Count > 1)
        {
            await BoundedFanOut.ForEachAsync(
                pending,
                BoundedFanOut.DefaultWidth,
                bucket => bucket.Bucket.Count == 0
                    ? Task.CompletedTask
                    : MergeShardBatchAsync(routing, bucket.ShardIndex, bucket.Bucket, cancellationToken)).ConfigureAwait(false);
        }

        return total;
    }

    private async Task MergeShardBatchAsync(
        RoutingInfo routing,
        int shardIndex,
        Dictionary<string, LwwValue<byte[]>> batch,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var shard = grainFactory.GetGrain<IShardRootGrain>($"{routing.PhysicalTreeId}/{shardIndex}");
        await MergeShardBatchWithRetryAsync(shard, batch, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Merges one shard's restore batch inside the <see cref="ShardActivationRetry"/>
    /// envelope, so a cold or re-placed shard root that surfaces
    /// <see cref="ShardActivationTimeoutException"/> (or transient silo churn) is
    /// retried rather than failing the whole restore in its Applying phase
    /// (issue #6405). <see cref="IShardRootGrain.MergeManyAsync"/> is a
    /// last-writer-wins CRDT merge, so re-sending the batch is idempotent.
    /// </summary>
    internal static Task MergeShardBatchWithRetryAsync(
        IShardRootGrain shard,
        Dictionary<string, LwwValue<byte[]>> batch,
        CancellationToken cancellationToken) =>
        ShardActivationRetry.RunAsync(
            async () =>
            {
                using (LatticeAccessGateContext.EnterSystemOrigin())
                {
                    await shard.MergeManyAsync(batch).ConfigureAwait(false);
                }
            },
            cancellationToken);

    /// <summary>
    /// Streams the decoded raw entries of every manifest in the chain (base-first),
    /// filtered to the requested key range. Each artifact chunk is an
    /// Orleans-serialized <see cref="LwwEntry"/> array written by the capture engine,
    /// so a restore decodes it symmetrically.
    /// </summary>
    private async IAsyncEnumerable<LwwEntry> StreamChainEntriesAsync(
        IReadOnlyList<BackupManifest> chain,
        string? rangeStart,
        string? rangeEnd,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        foreach (var manifest in chain)
        {
            foreach (var descriptor in manifest.ContentDescriptors)
            {
                await foreach (var chunk in sink.ReadArtifactAsync(descriptor.ArtifactId, cancellationToken)
                    .ConfigureAwait(false))
                {
                    var entries = (serializer.Deserialize<LwwEntry[]>(chunk) ?? throw new InvalidOperationException("The stored backup chunk deserialized to null."));
                    foreach (var entry in entries)
                    {
                        if (InRange(entry.Key, rangeStart, rangeEnd))
                        {
                            yield return entry;
                        }
                    }
                }
            }
        }
    }

    // ---- Validation ------------------------------------------------------

    /// <summary>
    /// The pre-apply trust-boundary check: every referenced artifact must exist and
    /// its streamed bytes must re-hash to the content digest recorded on the
    /// manifest. The sink does not sign or encrypt, so this is the integrity gate.
    /// </summary>
    private async Task ValidateManifestAsync(BackupManifest manifest, MissingChanges missing, CancellationToken cancellationToken)
    {
        foreach (var descriptor in manifest.ContentDescriptors)
        {
            using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
            var seenAny = false;
            await foreach (var chunk in sink.ReadArtifactAsync(descriptor.ArtifactId, cancellationToken)
                .ConfigureAwait(false))
            {
                seenAny = true;
                hasher.AppendData(chunk.Span);
                if (manifest.Kind == BackupKind.Incremental) missing.Observe(serializer, chunk);
            }

            // A descriptor with ChunkCount == 0 is a legitimately empty artifact
            // (an empty increment or empty full backup) that streamed no chunks;
            // its bytes hash to SHA-256("") and are validated by the digest check
            // below. Only a descriptor that claims chunks yet streams none is a
            // genuine integrity failure.
            if (!seenAny && descriptor.ChunkCount > 0)
            {
                throw new LatticeRestoreValidationException(
                    $"Backup '{manifest.Id}' references artifact '{descriptor.ArtifactId}', which is absent from the sink.");
            }

            var actual = BackupContentHash.ToHexLowerAndReset(hasher);
            if (!string.Equals(actual, descriptor.ContentHash, StringComparison.Ordinal))
            {
                throw new LatticeRestoreValidationException(
                    $"Artifact '{descriptor.ArtifactId}' of backup '{manifest.Id}' failed integrity validation: "
                    + $"expected content digest {descriptor.ContentHash}, computed {actual}.");
            }
        }
    }

    // ---- Chain / scope helpers ------------------------------------------

    /// <summary>
    /// Walks the manifest's base-backup chain and returns it base-first, so a full
    /// backup is replayed first and its increments layered in capture order.
    /// </summary>
    private async Task<IReadOnlyList<BackupManifest>> BuildChainAsync(
        BackupManifest tip,
        CancellationToken cancellationToken)
    {
        var chain = new List<BackupManifest> { tip };
        var seen = new HashSet<string>(StringComparer.Ordinal) { tip.Id };
        var current = tip;

        while (current.BaseBackupId is { } baseId)
        {
            if (!seen.Add(baseId))
            {
                throw new LatticeRestoreValidationException(
                    $"Backup chain for '{tip.Id}' contains a cycle at '{baseId}'.");
            }

            var baseManifest = await ReadManifestAsync(baseId, cancellationToken).ConfigureAwait(false)
                ?? throw new LatticeRestoreValidationException(
                    $"Backup '{current.Id}' references base backup '{baseId}', which is missing.");

            chain.Add(baseManifest);
            current = baseManifest;
        }

        chain.Reverse();
        return chain;
    }

    private async Task<BackupManifest?> ReadManifestAsync(string backupId, CancellationToken cancellationToken)
    {
        var manifest = await catalog.GetAsync(backupId, cancellationToken).ConfigureAwait(false);
        return manifest ?? await sink.ReadManifestAsync(backupId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Resolves the effective restore scope, retargeted to the target tree. A
    /// requested sub-scope must fall within the captured scope; the whole captured
    /// scope is used when none is requested.
    /// </summary>
    private static BackupScopeSelector ResolveEffectiveScope(
        BackupScopeSelector? requested,
        BackupScopeSelector captured,
        string targetTreeId)
    {
        if (requested is null)
        {
            return Retarget(captured, targetTreeId);
        }

        var (capturedStart, capturedEnd) = BackupScopeRange.Resolve(captured);
        var (requestedStart, requestedEnd) = BackupScopeRange.Resolve(requested);
        if (!RangeContains(capturedStart, capturedEnd, requestedStart, requestedEnd))
        {
            throw new LatticeRestoreValidationException(
                $"The requested restore scope ({requested.Kind} '{requested.KeyOrPrefix}') falls outside the "
                + $"captured backup scope ({captured.Kind} '{captured.KeyOrPrefix}').");
        }

        return Retarget(requested, targetTreeId);
    }

    private static BackupScopeSelector Retarget(BackupScopeSelector scope, string targetTreeId) =>
        new(scope.Kind, targetTreeId, scope.KeyOrPrefix);

    /// <summary>
    /// Authorizes the <b>captured source scope</b> of every manifest in
    /// <paramref name="manifests"/> whose tree differs from
    /// <paramref name="targetTreeId"/>, so a retargeting restore can never
    /// materialize a tree the caller holds nothing on.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A restore has two identifiers: the tree it writes into, and the tree the
    /// backup was captured from. The target is gated by
    /// <see cref="BackupAccessAuthorizer.AuthorizeRestoreAsync"/>. The source was
    /// not gated at all, because the effective scope is retargeted onto the
    /// caller-supplied target tree before the check - so a caller holding
    /// <see cref="LatticeOperation.Restore"/> on a tree it owns could have the
    /// contents of any other tree written into it, gated only on knowledge of a
    /// backup id.
    /// </para>
    /// <para>
    /// The source is gated with the <see cref="LatticeOperation.Backup"/>
    /// capability, matching every other manifest-consuming verb on the backup
    /// control facade (describe, delete, export, health), and matching the
    /// authority the caller would have needed to capture the manifest itself.
    /// The scope put to the gate is the effective restore scope retargeted back
    /// onto the source tree, so only the range actually replayed is authorized -
    /// never the whole captured scope.
    /// </para>
    /// <para>
    /// A same-tree restore is skipped: the source id is then the target id, which
    /// the restore check already covered, so the supported same-tree workflow
    /// needs no <c>Backup</c> grant it did not need before. Only a genuine
    /// cross-tree retarget - clone, disaster recovery into a new id, environment
    /// seeding - now additionally requires <c>Backup</c> over the source.
    /// </para>
    /// </remarks>
    private async Task AuthorizeCapturedSourcesAsync(
        IReadOnlyList<BackupManifest> manifests,
        BackupScopeSelector effectiveScope,
        string targetTreeId,
        CancellationToken cancellationToken)
    {
        HashSet<string>? authorized = null;
        foreach (var manifest in manifests)
        {
            var sourceTreeId = manifest.Scope.TreeId;
            if (string.Equals(sourceTreeId, targetTreeId, StringComparison.Ordinal))
            {
                continue;
            }

            authorized ??= new HashSet<string>(StringComparer.Ordinal);
            if (!authorized.Add(sourceTreeId))
            {
                continue;
            }

            await authorizer
                .AuthorizeBackupAsync(Retarget(effectiveScope, sourceTreeId), cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private static bool RangeContains(string? outerStart, string? outerEnd, string? innerStart, string? innerEnd)
    {
        var lowerOk = outerStart is null
            || (innerStart is not null && string.CompareOrdinal(innerStart, outerStart) >= 0);
        var upperOk = outerEnd is null
            || (innerEnd is not null && string.CompareOrdinal(innerEnd, outerEnd) <= 0);
        return lowerOk && upperOk;
    }

    private static bool InRange(string key, string? startInclusive, string? endExclusive) =>
        (startInclusive is null || string.CompareOrdinal(key, startInclusive) >= 0)
        && (endExclusive is null || string.CompareOrdinal(key, endExclusive) < 0);

    private static string DeriveOperationId(
        LatticeRestoreRequest request,
        string targetTreeId,
        BackupScopeSelector scope)
    {
        var seed = string.Join(
            '\u001f',
            request.BackupId,
            targetTreeId,
            scope.Kind.ToString(),
            scope.KeyOrPrefix ?? string.Empty,
            request.Mode.ToString());
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(seed));
        return Convert.ToHexStringLower(hash);
    }

    private static string ShadowTreeId(string targetTreeId, string operationId)
    {
        var shortId = operationId.Length > 16 ? operationId[..16] : operationId;
        return $"{targetTreeId}{RestoreCopyPlanner.ShadowInfix}{shortId}";
    }
}
