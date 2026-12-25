using System.Diagnostics;
using System.Globalization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.Grains;
using Orleans.Lattice.Wal;
using Orleans.Serialization;
using Orleans.Lattice.Operations;

namespace Orleans.Lattice.Backup;

/// <summary>
/// The default <see cref="ILatticeBackupCaptureService"/>. Rides the core
/// zero-observable-writes snapshot cursor for point-in-time isolation and drains
/// the pinned cut through the internal raw-entry seam
/// (<see cref="ILatticeCursorGrain.NextRawEntriesAsync"/>) so every captured
/// entry carries its full last-writer-wins envelope. The value payload streams
/// to the sink one page at a time - the whole scope is never buffered - while the
/// per-key descriptors and the streamed-content digest are accumulated for the
/// manifest.
/// </summary>
internal sealed class LatticeBackupCaptureService(
    IGrainFactory grainFactory,
    ILatticeBackupSink sink,
    ILatticeBackupCatalogStore catalog,
    BackupAccessAuthorizer authorizer,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    IOptions<LatticeBackupOptions> backupOptions,
    ILatticeMergeModeResolver mergeModeResolver,
    Serializer serializer,
    ICommitLogReader commitLogReader,
    IWalSubscriber walSubscriber,
    LatticeOptionsResolver optionsResolver,
    IWalCursorRegistry cursorRegistry,
    IOptions<Orleans.Configuration.ClusterOptions> clusterOptions,
    ILogger<LatticeBackupCaptureService> logger,
    ITenantAdmissionController? admission = null,
    ILatticeOriginClusterIdResolver? originClusterIdResolver = null,
    IBackupPublicationGate? publicationGate = null)
    : ILatticeBackupCaptureService, ILatticeBackupIncrementalCaptureService
{
    // Shards whose baselines one spill call flushes (issue #6378): small
    // enough that one call stays well inside the grain response timeout.
    internal const int SpillSliceShards = 8;

    // Every publish passes through the scope's per-id hold (issue #5418); built
    // outside a silo, the service publishes directly.
    private readonly IBackupPublicationGate _publicationGate =
        publicationGate ?? new DirectBackupPublicationGate(new BackupPublisher(catalog, sink));

    // The id of the cluster hosting this capture engine: the vantage point that
    // authors every capture and owns the WAL cursor lineage. Stamped onto every
    // manifest (full and incremental) so a chain is bound to its capturing
    // cluster. Read once from ClusterOptions; falls back to the Orleans default
    // cluster id when unset so the stamp is never null on a fresh capture.
    private readonly string _capturingClusterId =
        string.IsNullOrEmpty(clusterOptions?.Value.ClusterId)
            ? Orleans.Configuration.ClusterOptions.DefaultClusterId
            : clusterOptions.Value.ClusterId;

    /// <inheritdoc />
    public Task<LatticeBackupCaptureResult> CaptureAsync(
        LatticeBackupCaptureRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CaptureTreeAsync(request.Name, request.Scope, request.PageSize, cancellationToken);
    }

    /// <summary>
    /// Charges one capture against the calling tenant's request-rate budget.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A capture is the largest tenant-triggerable read the platform offers: it
    /// drains the whole of a pinned cut through the raw-entry seam. Every page of
    /// that drain runs inside a
    /// <see cref="LatticeAccessGateContext.EnterSystemOrigin"/> scope, which is
    /// necessary - the collector reads snapshot leaf grains as infrastructure -
    /// but has the side effect that the data-plane read charge never sees it. A
    /// tenant could therefore drive an unbounded sequence of full-keyspace scans
    /// at no budgetary cost, which is the noisy-neighbour hole the read charge
    /// exists to close, reached through a different verb.
    /// </para>
    /// <para>
    /// Charged here, at the capture seam, strictly <em>after</em>
    /// <see cref="BackupAccessAuthorizer"/> has admitted the scope and before the
    /// system-origin drain begins. That ordering is the same invariant the data
    /// plane observes: the tenant billed is a caller assertion, and only the
    /// authorization step validates it.
    /// </para>
    /// <para>
    /// One charge per capture, not per page. It bounds the rate at which captures
    /// can be <em>initiated</em>, which is the vector here, while a single
    /// capture's size is already bounded by
    /// <see cref="LatticeOptions.MaxSnapshotReplayEntries"/>. An
    /// infrastructure-authored capture (a scheduled backup running system-origin)
    /// is exempt, as it is from every other tenant charge.
    /// </para>
    /// </remarks>
    private void ThrowIfCaptureNotAdmitted(string treeId)
    {
        if (admission is not { IsActive: true } || LatticeAccessGateContext.IsSystemOrigin)
        {
            return;
        }

        var tenant = LatticeActiveTenantContext.Current ?? TenantId.Default;
        if (!admission.IsReadAdmitted(tenant, treeId))
        {
            throw new LatticeTenantAccessDeniedException(
                $"Tenant '{tenant}' is not admitted to capture a backup of tree '{treeId}'.");
        }
    }

    /// <summary>
    /// Whether <paramref name="manifest"/> or an increment below it names a key of CRDT kind. Up to
    /// v10.6.0 such an increment lacks the changes of that key (issue #7106), and one on top of it would
    /// not bring them back. A current increment names such a key only for a delete or, in a tree that
    /// declares a merge mode, for a plain write or a moved row, too. Such a tree gets a full backup more
    /// often than it needs, at least every second time.
    /// </summary>
    private async Task<bool> ChainMayMissCrdtChangesAsync(BackupManifest manifest, CancellationToken cancellationToken)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var current = manifest; current is { Kind: BackupKind.Incremental } && seen.Add(current.Id);)
        {
            foreach (var key in current.KeyDescriptors)
            {
                if (key.MergeMode == BackupKeyMergeMode.Crdt) return true;
            }

            if (current.BaseBackupId is not { } baseId) return false;
            current = await sink.ReadManifestAsync(baseId, cancellationToken).ConfigureAwait(false);
        }

        return false;
    }

    /// <inheritdoc />
    public async Task<LatticeBackupCaptureResult> CaptureIncrementalAsync(
        LatticeBackupIncrementalCaptureRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        var stopwatch = Stopwatch.StartNew();

        BackupManifest baseManifest;
        try
        {
            baseManifest = await sink.ReadManifestAsync(request.BaseBackupId, cancellationToken).ConfigureAwait(false)
                ?? throw new KeyNotFoundException(
                    $"No base backup was found for id '{request.BaseBackupId}'. An incremental backup "
                    + "requires an existing base backup to layer on.");
        }
        catch (Exception ex) when (LatticeBackupMetrics.EmitCaptureFailure(
            BackupKind.Incremental, LatticeBackupMetrics.PhaseRead, ex))
        {
            throw;
        }

        // The forward WAL drain has no up-front total, so the capture phase reports
        // no units rather than a fabricated one (#4122).
        var progress = LatticeOperationProgress.Current;
        if (progress is not null)
        {
            await progress.ReportAsync(BackupOperationPhases.Capturing).ConfigureAwait(false);
        }

        // The increment inherits the base backup's scope so the chain restores as a
        // coherent region; the request scope is advisory (the scheduler passes the
        // scope it holds, which is the base's scope).
        var scope = baseManifest.Scope;
        var treeId = scope.TreeId;

        // Chain affinity: an incremental chain is bound to its base's capturing
        // cluster. Resolve the base's capturing cluster (a legacy null stamp is
        // treated as the local cluster so a pre-stamp base stays extendable). If it
        // is NOT this cluster, an "extend this chain" request arrived on a different
        // cluster; it cannot resume a lineage owned elsewhere, so it starts a fresh
        // full backup here (a new chain with its own local stamp) rather than
        // forking the base chain. This reuses the same fall-back-to-full path the
        // trimmed-WAL / range-delete cases use.
        var baseCapturingClusterId = baseManifest.CapturingClusterId ?? _capturingClusterId;
        if (!string.Equals(baseCapturingClusterId, _capturingClusterId, StringComparison.Ordinal))
        {
            logger.LogInformation(
                "Incremental extend request for base {BaseBackupId} of tree {TreeId} arrived on cluster "
                + "{LocalClusterId} but the base chain is owned by capturing cluster {BaseClusterId}; "
                + "starting a fresh full backup on this cluster instead of forking the chain.",
                request.BaseBackupId, treeId, _capturingClusterId, baseCapturingClusterId);
            LatticeBackupMetrics.RecordCaptureRetry(LatticeBackupMetrics.ReasonIncrementalFallback);
            return await CaptureTreeAsync(request.Name, scope, request.PageSize, cancellationToken)
                .ConfigureAwait(false);
        }

        // Fail-closed authorization before anything else is touched, matching the
        // full-capture path.
        try
        {
            await authorizer.AuthorizeBackupAsync(scope, cancellationToken).ConfigureAwait(false);

            // Then, and only then, charge the capture against the tenant's budget.
            ThrowIfCaptureNotAdmitted(treeId);
        }
        catch (Exception ex) when (LatticeBackupMetrics.EmitCaptureFailure(
            BackupKind.Incremental, LatticeBackupMetrics.PhaseSnapshotOpen, ex))
        {
            throw;
        }

        // Legacy base (issue #4686): a manifest captured before the base recorded the
        // atomic writes it held pre-saga because they were undecided cannot hand them
        // on, so an increment layered on it could omit a batch committed before the
        // increment's decision snapshot that has no record in its window. It is not
        // knowable which sagas those are, so fail closed and start a new, fully
        // recorded chain.
        if (PredatesUndecidedSagaRecording(baseManifest.ConsistencyCut))
        {
            logger.LogWarning(
                "Base backup {BaseBackupId} of tree {TreeId} predates undecided-saga recording; "
                + "falling back to a full backup.",
                request.BaseBackupId, treeId);
            LatticeBackupMetrics.RecordCaptureRetry(LatticeBackupMetrics.ReasonIncrementalFallback);
            return await CaptureTreeAsync(request.Name, scope, request.PageSize, cancellationToken)
                .ConfigureAwait(false);
        }

        if (await ChainMayMissCrdtChangesAsync(baseManifest, cancellationToken).ConfigureAwait(false))
        {
            logger.LogWarning(
                "The chain of base backup {BaseBackupId} of tree {TreeId} has an increment that may lack changes of "
                + "counters, sets or maps; falling back to a full backup.",
                request.BaseBackupId, treeId);
            LatticeBackupMetrics.RecordCaptureRetry(LatticeBackupMetrics.ReasonIncrementalFallback);
            return await CaptureTreeAsync(request.Name, scope, request.PageSize, cancellationToken)
                .ConfigureAwait(false);
        }

        // Issue #7110: the offsets of the base belong to the log of one physical copy.
        var consumerId = IncrementalConsumerId(treeId);
        var log = await ResolveLogAsync(treeId).ConfigureAwait(false);
        if (!log.IsThatOf(baseManifest.ConsistencyCut))
        {
            logger.LogWarning(
                "Base backup {BaseBackupId} of tree {TreeId} was taken from another physical copy than {WalTreeId}, or "
                + "does not say from which; falling back to a full backup.",
                request.BaseBackupId, treeId, log.TreeId);

            await ReleaseLogAsync(baseManifest.ConsistencyCut.WalTreeId ?? treeId, log.TreeId, consumerId, cancellationToken)
                .ConfigureAwait(false);
            LatticeBackupMetrics.RecordCaptureRetry(LatticeBackupMetrics.ReasonIncrementalFallback);
            return await CaptureTreeAsync(request.Name, scope, request.PageSize, cancellationToken)
                .ConfigureAwait(false);
        }

        var partitions = await optionsResolver.GetWalPartitionsAsync(log.TreeId).ConfigureAwait(false);
        var baseOffsets = ResolveBaseOffsets(baseManifest.ConsistencyCut, partitions);

        // Fall-off detection: if retention trimmed the WAL past the base resume
        // point on any partition, a clean forward delta is impossible - fall back
        // to a fresh full backup with the base's scope rather than emit a torn
        // increment. This is normal control flow, so it records a capture-retry
        // (fallback) rather than a failure; the delegated full capture emits its
        // own success / failure metrics.
        if (await HasFallenOffAsync(log.TreeId, partitions, baseOffsets, cancellationToken).ConfigureAwait(false))
        {
            logger.LogWarning(
                "Base backup {BaseBackupId} resume point fell off the WAL for tree {TreeId}; "
                + "falling back to a full backup.",
                request.BaseBackupId, treeId);
            LatticeBackupMetrics.RecordCaptureRetry(LatticeBackupMetrics.ReasonIncrementalFallback);
            return await CaptureTreeAsync(request.Name, scope, request.PageSize, cancellationToken)
                .ConfigureAwait(false);
        }

        string? startInclusive;
        string? endExclusive;
        DateTimeOffset createdAtUtc;
        string artifactId;
        IncrementalDeltaCollector collector;
        var gateHeld = false;
        try
        {
            // Pin the WAL at the base frontier so garbage collection cannot trim
            // entries we still need to read while we drain forward. The pin is a fixed
            // floor for the duration of the drain and is advanced to the increment
            // frontier once the delta is captured.
            var baseFrontier = new HybridLogicalClock { WallClockTicks = baseManifest.ConsistencyCut.HlcTimestamp };
            if (baseFrontier > HybridLogicalClock.Zero)
            {
                await cursorRegistry.ReportCursorAsync(log.TreeId, consumerId, baseFrontier, cancellationToken)
                    .ConfigureAwait(false);
            }

            (startInclusive, endExclusive) = BackupScopeRange.Resolve(scope);
            createdAtUtc = DateTimeOffset.UtcNow;
            artifactId = BuildArtifactId(scope, createdAtUtc);

            // Issue #4589: an atomic write's prepared writes in the delta window are
            // resolved against the same #4485 decision gate a full capture resolves
            // its pending buckets against. The gate is taken before the drain, so a
            // batch committed in its decision snapshot (D0) has every prepare in the
            // WAL by then, and it is held - renewed - until the drain has caught up,
            // so the snapshot stays readable for every transaction the drain meets.
            // Writes are never blocked; only new saga decisions wait.
            var gateToken = Guid.NewGuid();
            var gateHighWater = await TxRegistryFanOut.AcquireCaptureGateAsync(
                grainFactory, treeId, gateToken, TxRegistryCaptureGateMode.Gate, SnapshotDecisionGateContext.Lease)
                .ConfigureAwait(false);
            var gateLost = false;
            try
            {
                bool renewed;
                using (var renewStop = new CancellationTokenSource())
                {
                    var renewal = RenewSetGateAsync(
                        grainFactory, [treeId], [gateHighWater], gateToken, renewStop.Token);
                    try
                    {
                        collector = new IncrementalDeltaCollector(
                            serializer,
                            walSubscriber,
                            log.TreeId,
                            consumerId,
                            partitions,
                            baseOffsets,
                            startInclusive,
                            endExclusive,
                            ResolveTreeMergeMode(treeId),
                            request.PageSize,
                            async (txIds, _) =>
                            {
                                try
                                {
                                    return await TxRegistryFanOut.GetCaptureGateStatusManyAsync(
                                        grainFactory, treeId, gateToken, txIds).ConfigureAwait(false);
                                }
                                catch (TxDecisionGateRefusedException)
                                {
                                    // The gate lapsed: no decision snapshot to resolve
                                    // against. Every transaction reads undecided, which is
                                    // safe, and the attempt is abandoned below.
                                    gateLost = true;
                                    return new Dictionary<Guid, TxStatus>();
                                }
                            },
                            baseManifest.ConsistencyCut.UndecidedSagaIds,
                            originClusterIdResolver?.Resolve(optionsResolver.GetMetricTreeId(treeId)));

                        // Stream the delta pages to the sink; the collector accumulates the
                        // manifest metadata and the new per-partition offset frontier as each page
                        // passes through.
                        await sink.WriteArtifactAsync(
                            artifactId,
                            collector.StreamAsync(cancellationToken),
                            cancellationToken).ConfigureAwait(false);
                    }
                    finally
                    {
                        renewStop.Cancel();
                        renewed = await renewal.ConfigureAwait(false);
                    }
                }

                gateHeld = renewed && !gateLost;
            }
            finally
            {
                // Release with validation: the snapshot is trusted only if the gate
                // was held, without a lapse, on every registry key throughout.
                if (!await TxRegistryFanOut.ReleaseCaptureGateAsync(grainFactory, treeId, gateHighWater, gateToken)
                        .ConfigureAwait(false))
                {
                    gateHeld = false;
                }
            }
        }
        catch (Exception ex) when (LatticeBackupMetrics.EmitCaptureFailure(
            BackupKind.Incremental, LatticeBackupMetrics.PhaseExport, ex))
        {
            throw;
        }

        // Read after the drain: writes that went to another copy meanwhile are not in this log.
        var present = await ResolveLogAsync(treeId).ConfigureAwait(false);
        var hasMoved = present != log;

        // A trim that raced the up-front check, a move to another copy, a range delete or a CRDT change that the
        // uniform point-keyed artifact cannot faithfully encode, a committed atomic write the
        // window does not hold whole, or a decision gate that was not held throughout
        // abandons the delta for a fresh full backup. The partial artifact is
        // addressed by this capture's artifact id and simply orphaned.
        if (collector.FellOffLog || hasMoved || collector.RequiresFullFallback || collector.RequiresSagaFallback || !gateHeld)
        {
            logger.LogWarning(
                "Incremental capture on base {BaseBackupId} for tree {TreeId} fell back to a full backup ({Reason}).",
                request.BaseBackupId,
                treeId,
                collector.FellOffLog
                    ? "the WAL trimmed past the base resume point mid-drain"
                    : hasMoved
                    ? "the tree moved to another physical copy mid-drain"
                    : collector.RequiresFullFallback
                        ? collector.FullFallbackReason
                        : collector.RequiresSagaFallback
                            ? "a committed atomic write's prepares precede the delta window"
                            : "the saga decision gate was not held for the whole drain");

            // The fresh full backup starts a new chain, so this chain's held-back
            // atomic writes no longer need the WAL kept for them.
            await ReleaseLogAsync(log.TreeId, present.TreeId, consumerId, cancellationToken).ConfigureAwait(false);
            LatticeBackupMetrics.RecordCaptureRetry(LatticeBackupMetrics.ReasonIncrementalFallback);
            return await CaptureTreeAsync(request.Name, scope, request.PageSize, cancellationToken)
                .ConfigureAwait(false);
        }

        try
        {
            // The chained content address (BackupIdentity.Increment): an identical
            // delta on the same base re-derives an existing increment's id, and the
            // publish below republishes it in place.
            var backupId = BackupIdentity.Increment(request.BaseBackupId, collector.ContentHash);
            var lattice = grainFactory.GetGrain<ILattice>(treeId);
            var topology = await BuildTopologyAsync(lattice, startInclusive, endExclusive, cancellationToken, logger)
                .ConfigureAwait(false);
            var consistencyCut = BuildIncrementalCut(
                baseManifest.ConsistencyCut,
                collector.NewPartitionOffsets(),
                collector.HighestHlc,
                collector.PerOriginHighWater,
                collector.CarriedUndecided) with { WalTreeId = log.TreeId, WalTreeLineage = log.Lineage };
            var provenance = BuildProvenance(collector.PerOriginHighWater);

            var contentDescriptor = new BackupContentDescriptor(
                artifactId,
                collector.ContentHash,
                collector.ByteLength,
                collector.ChunkCount,
                scope);

            var manifest = new BackupManifest(
                id: backupId,
                name: request.Name,
                createdAtUtc: createdAtUtc,
                kind: BackupKind.Incremental,
                scope: scope,
                consistencyCut: consistencyCut,
                topology: topology,
                structuralDigest: ComputeStructuralDigest(topology.ShardRootDigests),
                keyDescriptors: collector.KeyDescriptors,
                contentDescriptors: new[] { contentDescriptor },
                provenance: provenance,
                baseBackupId: request.BaseBackupId,
                compressionDictionary: null,
                capturingClusterId: baseCapturingClusterId);

            if (progress is not null)
            {
                await progress.ReportAsync(BackupOperationPhases.Cataloguing).ConfigureAwait(false);
            }

            // Published through the scope's per-id hold (issue #5418), which also
            // runs the fence against a concurrent retention pass (issue #5357): the
            // base was read once, before the drain, and a pass may have begun to
            // prune it since, in which case the increment is abandoned and nothing
            // of it stays published (BackupPublisher).
            var published = await _publicationGate.PublishIncrementAsync(manifest, cancellationToken)
                .ConfigureAwait(false);
            if (published is not null)
            {
                manifest = published;

                // Advance the WAL pin to the increment frontier so GC can now reclaim the
                // entries we have captured; the next increment re-pins from its own base.
                // An atomic write the increment held back (#4589) keeps its entries pinned
                // through the blocked floor until a later increment resolves it; the report
                // replaces the previous floor, so a floor nothing still needs is cleared.
                await cursorRegistry.ReportCursorAsync(
                    log.TreeId, consumerId, collector.HighestHlc, collector.BlockedFloor, cancellationToken)
                    .ConfigureAwait(false);

                LatticeBackupMetrics.RecordCaptureSuccess(
                    manifest,
                    stopwatch.Elapsed.TotalMilliseconds,
                    collector.ByteLength,
                    manifest.ContentDescriptors.Count,
                    collector.KeyDescriptors.Count);
                var baseCutAgeMs = Math.Max(0d, (createdAtUtc - baseManifest.CreatedAtUtc).TotalMilliseconds);
                LatticeBackupMetrics.RecordIncrementalLag(collector.KeyDescriptors.Count, baseCutAgeMs);

                logger.LogInformation(
                    "Captured incremental backup {BackupId} of tree {TreeId} on base {BaseBackupId} "
                    + "({KeyCount} delta entries, {ByteLength} bytes).",
                    backupId, treeId, request.BaseBackupId, collector.KeyDescriptors.Count, collector.ByteLength);

                return new LatticeBackupCaptureResult(backupId, manifest);
            }
        }
        catch (Exception ex) when (LatticeBackupMetrics.EmitCaptureFailure(
            BackupKind.Incremental, LatticeBackupMetrics.PhaseManifestCommit, ex))
        {
            throw;
        }

        // The base was pruned while the increment drained: the publish withdrew the
        // increment's sink manifest, under the id's hold, so nothing - a restore by
        // id, a catalog rebuild - can find an increment with no base. This capture's
        // own artifact, which nothing else can name, is deleted; then a fresh full
        // backup starts, exactly as the other unusable-base cases do.
        logger.LogWarning(
            "Base backup {BaseBackupId} of tree {TreeId} was pruned by retention while the increment "
            + "drained; falling back to a full backup.",
            request.BaseBackupId, treeId);
        await sink.DeleteArtifactAsync(artifactId, cancellationToken).ConfigureAwait(false);
        await cursorRegistry.ReportCursorAsync(
            log.TreeId, consumerId, HybridLogicalClock.Zero, blockedAtHlc: null, cancellationToken).ConfigureAwait(false);
        LatticeBackupMetrics.RecordCaptureRetry(LatticeBackupMetrics.ReasonIncrementalFallback);
        return await CaptureTreeAsync(request.Name, scope, request.PageSize, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<LatticeBackupSetCaptureResult> CaptureSetAsync(
        LatticeBackupSetCaptureRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        var scopes = request.Scopes;

        // Members of a multi-tree set are captured with their catalog row deferred
        // to the set's membership stamp (issue #5449), so each member's row is
        // registered once, already stamped. Registered first and re-registered by
        // the stamp, a member was an ordinary listed backup in between: a retention
        // pass could prune it, and the stamp then re-registered its row over the
        // artifact the pass had deleted. A member nothing will stamp - the set
        // failed, or a fenced attempt was discarded - is registered unstamped, as an
        // ordinary per-tree backup.
        var unregistered = new List<LatticeBackupCaptureResult>();
        try
        {
            // Single-tree or non-flagged sets issue no cross-tree coordination: each
            // member takes the cheap per-tree cut, exactly as a direct CaptureAsync
            // would. This keeps the common case free of the fence machinery.
            if (!request.CrossTreeConsistent || scopes.Count == 1)
            {
                var plainMembers = await CaptureMembersAsync(request, unregistered, cancellationToken).ConfigureAwait(false);

                var plainManifest = BuildSetManifest(request.Name, plainMembers, crossTreeConsistent: false, fence: null);
                var stampedPlainMembers = await StampSetMembershipAsync(plainManifest, plainMembers, unregistered, cancellationToken)
                    .ConfigureAwait(false);
                return new LatticeBackupSetCaptureResult(plainManifest, stampedPlainMembers);
            }

            return await CaptureFencedSetAsync(request, unregistered, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (unregistered.Count > 0)
        {
            logger.LogWarning(
                ex,
                "Backup set '{SetName}' failed; registering its {MemberCount} captured member(s) as unstamped backups.",
                request.Name,
                unregistered.Count);
            await RegisterUnstampedAsync(unregistered, CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Registers, unstamped, every captured set member whose catalog row was
    /// deferred to a stamp that will not run, and empties <paramref name="unregistered"/>.
    /// </summary>
    private async Task RegisterUnstampedAsync(
        List<LatticeBackupCaptureResult> unregistered,
        CancellationToken cancellationToken)
    {
        while (unregistered.Count > 0)
        {
            await _publicationGate.RegisterAsync(unregistered[0].Manifest, cancellationToken).ConfigureAwait(false);
            unregistered.RemoveAt(0);
        }
    }

    /// <summary>
    /// Captures a cross-tree-consistent set behind a single causal fence. Each
    /// attempt fences every member's saga decision registry (no new cross-tree
    /// saga can register on the set), drains every in-flight cross-tree saga
    /// touching the set to a terminal decision, then holds a single saga
    /// decision gate across every member (issue #4485), re-checks that no
    /// cross-tree saga is still delegated on any member, selects the fence,
    /// captures every tree, and re-observes. The attempt is accepted only when
    /// the re-check was clean, no cross-tree saga registered on the set during
    /// the capture window (each registry's monotonic epoch is unchanged and
    /// nothing is in-flight), and the gate was held without a lapse throughout.
    /// Each member resolves the sagas still pending in its baselines against its
    /// own decisions as of the gate, and under the gate no decision is recorded
    /// anywhere on the set: a cross-tree batch finalized on every member before
    /// the gate is uniformly visible, and one finalized on none is uniformly
    /// absent - so no cross-tree batch is torn across the set boundary, and no
    /// batch is torn within a member either.
    /// </summary>
    private async Task<LatticeBackupSetCaptureResult> CaptureFencedSetAsync(
        LatticeBackupSetCaptureRequest request,
        List<LatticeBackupCaptureResult> unregistered,
        CancellationToken cancellationToken)
    {
        var scopes = request.Scopes;
        var options = backupOptions.Value;
        // Each tree's saga decision registry is sharded (issue #3501), so every
        // observation below sums across the tree's shards plus its legacy
        // registry, widened to the tree's durable shard high-water. The summed
        // epoch is monotonic because each term is and widening only adds terms.
        var registries = new string[scopes.Count];
        for (var i = 0; i < scopes.Count; i++)
        {
            registries[i] = scopes[i].TreeId;
        }

        var totalDrainWait = TimeSpan.Zero;
        var totalDrained = 0;

        // Authorize, admit, size-check and record the WAL head frontier of every
        // member up front, before any fence or gate is taken: none of it needs the
        // gate, and on a large set these per-tree round trips would otherwise
        // dominate the window in which saga decisions on the set are refused. The
        // WAL heads stay ahead of every later snapshot open, which is the only
        // ordering an incremental depends on (an entry landing in between is
        // re-read forward, a benign last-writer-wins overlap).
        var prepared = new PreparedTree[scopes.Count];
        for (var i = 0; i < scopes.Count; i++)
        {
            prepared[i] = await PrepareTreeAsync(scopes[i], cancellationToken).ConfigureAwait(false);
        }

        for (var attempt = 1; attempt <= options.MaxCrossTreeFenceAttempts; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // Issue #4485. One gate token covers every member tree for the whole
            // attempt. Step 0 FENCES each member's saga decision registry: no
            // NEW cross-tree saga can register a delegation on the set, so the
            // drain below terminates (a sub-saga refused at its park votes
            // Failed and its coordinator aborts; decisions are still recorded).
            var gateToken = Guid.NewGuid();
            var highWaters = new int[registries.Length];
            for (var i = 0; i < registries.Length; i++)
            {
                highWaters[i] = await TxRegistryFanOut.AcquireCaptureGateAsync(
                    grainFactory, registries[i], gateToken, TxRegistryCaptureGateMode.Fence, SnapshotDecisionGateContext.Lease)
                    .ConfigureAwait(false);
            }

            // The members' pinned snapshots. Owned by this attempt until the drain
            // takes each one; whatever is left when the attempt ends - discarded,
            // faulted or cancelled - is closed below.
            var pins = new List<PinnedTree>(scopes.Count);
            var pinnedAll = false;
            long fenceHlc = 0;
            var stable = false;
            var recheckClean = false;
            var valid = false;
            try
            {
                try
                {
                    bool renewed;
                    using (var renewStop = new CancellationTokenSource())
                    {
                        var renewal = RenewSetGateAsync(grainFactory, registries, highWaters, gateToken, renewStop.Token);
                        try
                        {
                            // Step 1: drain in-flight cross-tree sagas touching the set
                            // and capture the per-tree registration epoch at the drained
                            // moment. The drain runs OUTSIDE the decision gate: a
                            // cross-tree sub-saga drains only by recording its local
                            // finalize, which the gate would refuse.
                            var (epochBefore, drained, waited) = await DrainCrossTreeInFlightAsync(
                                grainFactory, registries, options, cancellationToken).ConfigureAwait(false);
                            totalDrainWait += waited;
                            totalDrained += drained;

                            // Step 2: GATE every member. From here no saga decision is
                            // recorded on any member tree, and each registry key has
                            // snapshotted its local decisions (D0).
                            for (var i = 0; i < registries.Length; i++)
                            {
                                var covered = await TxRegistryFanOut.AcquireCaptureGateAsync(
                                    grainFactory, registries[i], gateToken, TxRegistryCaptureGateMode.Gate, SnapshotDecisionGateContext.Lease)
                                    .ConfigureAwait(false);
                                highWaters[i] = Math.Max(highWaters[i], covered);
                            }

                            // Step 3: re-check under the gate. A cross-tree saga finalized
                            // on one member before its gate but still delegated on another
                            // would be post-saga on the first and pre-saga on the second;
                            // its live delegation row is what refuses the attempt. Under
                            // the fence no row can register, and under the gate none can
                            // be cached away, so a clean re-check is stable for the rest
                            // of the attempt.
                            recheckClean = true;
                            for (var i = 0; i < registries.Length; i++)
                            {
                                var underGate = await TxRegistryFanOut.ObserveCrossTreeInFlightAsync(
                                    grainFactory, registries[i]).ConfigureAwait(false);
                                if (!CrossTreeFenceWindow.IsRecheckClean(underGate.InFlightCount, underGate.UnresolvableCount))
                                {
                                    recheckClean = false;
                                    break;
                                }
                            }

                            if (recheckClean)
                            {
                                // Step 4: select the fence and pin every tree as of it:
                                // each member's point-in-time snapshot opens under the
                                // set's gate, resolving its pending buckets against its
                                // own D0, and freezes its baselines. Nothing is drained
                                // here - what the backup holds is fixed by the open - so
                                // the gate, and with it the window in which atomic
                                // decisions on the set's trees are refused, lasts only as
                                // long as the opens (issue #6067).
                                fenceHlc = DateTimeOffset.UtcNow.UtcTicks;
                                using (SnapshotDecisionGateContext.With(gateToken))
                                {
                                    await PinMembersAsync(prepared, pins, options, cancellationToken).ConfigureAwait(false);
                                }

                                pinnedAll = true;

                                // Step 5: re-observe. The window is stable iff no
                                // cross-tree saga registered on any set tree during the
                                // capture (epoch unchanged) and nothing is in-flight now.
                                //
                                // Both clauses observe a PROXY for cross-tree quiescence,
                                // not quiescence itself, and the two clauses cover
                                // different populations:
                                //
                                //  * The epoch clause covers exactly the sagas that
                                //    REGISTERED a cross-tree delegation on this tree during
                                //    the capture window. It is a monotonic counter compared
                                //    as a delta across the window, so a saga that
                                //    registered and finalized entirely inside the window is
                                //    still caught (the counter does not decrement), but a
                                //    saga that registered BEFORE the window is not covered
                                //    by it at all - that population is the drain gate's job
                                //    (step 1).
                                //  * The in-flight clause covers the delegation rows live
                                //    at the instant of the re-observation. It is an absolute
                                //    count, not a delta, so it is sensitive to a row that is
                                //    present now for any reason - including a row stranded
                                //    by a failed persist.
                                //
                                // The asymmetry matters: because the epoch is compared as a
                                // delta and the count absolutely, a spurious epoch bump is
                                // absorbed into the baseline and would be invisible here,
                                // whereas a spurious row is not. That is why
                                // TxRegistryGrain unwinds a failed Mark* persist by
                                // restoring the delegation rows rather than by bumping the
                                // epoch.
                                //
                                // Under the fence and gate this and the step-3 re-check are
                                // mutually redundant defence in depth: a row can be live
                                // here only if a lapsed lease admitted a registration,
                                // which also moves the epoch (the #4440 backup model fires
                                // only when both are skipped).
                                stable = true;
                                for (var i = 0; i < registries.Length; i++)
                                {
                                    var after = await TxRegistryFanOut.ObserveCrossTreeInFlightAsync(
                                        grainFactory, registries[i]).ConfigureAwait(false);
                                    if (!CrossTreeFenceWindow.IsStable(epochBefore[i], after.RegistrationEpoch, after.InFlightCount))
                                    {
                                        stable = false;
                                        break;
                                    }
                                }
                            }
                        }
                        finally
                        {
                            renewStop.Cancel();
                            renewed = await renewal.ConfigureAwait(false);
                        }
                    }

                    // Step 6: release with validation. The cut is accepted only when the
                    // gate was held without a lapse on every registry key of every member
                    // for the whole attempt, and no member's registry shard high-water
                    // moved; otherwise a decision may have crossed the capture.
                    valid = renewed;
                }
                finally
                {
                    // Every member's hold is released however the attempt ended, so
                    // a failed or cancelled capture never leaves sagas waiting on its
                    // lease.
                    for (var i = 0; i < registries.Length; i++)
                    {
                        if (!await TxRegistryFanOut.ReleaseCaptureGateAsync(grainFactory, registries[i], highWaters[i], gateToken)
                                .ConfigureAwait(false))
                        {
                            valid = false;
                        }
                    }
                }

                if (recheckClean && stable && valid && pinnedAll)
                {
                    // The gate is released: drain the pinned members one at a time
                    // while live writes and atomic decisions proceed on every tree.
                    var members = await WritePinnedMembersAsync(request, pins, unregistered, cancellationToken)
                        .ConfigureAwait(false);

                    var fence = new BackupSetFence(
                        fenceHlc, totalDrained, totalDrainWait.TotalMilliseconds, attempt);

                    BackupMetrics.CrossTreeFenceSelections.Add(
                        1, new KeyValuePair<string, object?>(BackupMetrics.TagTreeCount, scopes.Count),
                        LatticeTenantLabel.Platform);
                    if (totalDrained > 0)
                    {
                        BackupMetrics.CrossTreeFenceDrainedInFlight.Add(totalDrained, LatticeTenantLabel.Platform);
                    }
                    BackupMetrics.CrossTreeFenceDrainWaitMilliseconds.Record(totalDrainWait.TotalMilliseconds, LatticeTenantLabel.Platform);

                    logger.LogInformation(
                        "Captured cross-tree-consistent backup set '{SetName}' over {TreeCount} trees at fence hlc={FenceHlc} "
                        + "(attempt {Attempt}, drained {Drained} in-flight sagas over {DrainWaitMs}ms).",
                        request.Name, scopes.Count, fenceHlc, attempt, totalDrained, totalDrainWait.TotalMilliseconds);

                    var manifest = BuildSetManifest(request.Name, members, crossTreeConsistent: true, fence);
                    var stampedMembers = await StampSetMembershipAsync(manifest, members, unregistered, cancellationToken)
                        .ConfigureAwait(false);
                    return new LatticeBackupSetCaptureResult(manifest, stampedMembers);
                }

                // A cross-tree saga was still delegated under the gate, one registered
                // on the set mid-capture, or the gate was not held throughout: the
                // pinned snapshots may be torn. Nothing of them has been written, so
                // discarding the attempt only closes them (below); retry with a fresh
                // fence and gate.
                BackupMetrics.CrossTreeFenceRetries.Add(1, LatticeTenantLabel.Platform);
                logger.LogDebug(
                    "Backup set '{SetName}' fence attempt {Attempt} was not accepted (re-check clean: {RecheckClean}, "
                    + "window stable: {Stable}, gate held: {GateHeld}); retrying.",
                    request.Name, attempt, recheckClean, stable, valid);
            }
            finally
            {
                await ReleasePinsAsync(pins).ConfigureAwait(false);
            }
        }

        throw new LatticeBackupCrossTreeFenceException(
            $"Could not establish a stable cross-tree fence for backup set '{request.Name}' over "
            + $"{scopes.Count} trees within {options.MaxCrossTreeFenceAttempts} attempts: a cross-tree atomic "
            + "write was still in flight, or registered on the set, during each capture window, or the capture "
            + "could not hold the saga decision gate. Retry when the set is quieter or "
            + $"raise {nameof(LatticeBackupOptions.MaxCrossTreeFenceAttempts)}.");
    }

    /// <summary>
    /// Renews a backup set's capture hold on every member's registry keys every
    /// <see cref="SnapshotDecisionGateContext.RenewInterval"/> until
    /// <paramref name="stop"/> fires (issue #4485). Returns <see langword="false"/>
    /// as soon as any member's hold is found no longer live, so the attempt is
    /// discarded rather than accepted.
    /// </summary>
    private static async Task<bool> RenewSetGateAsync(
        IGrainFactory grainFactory,
        string[] registries,
        int[] highWaters,
        Guid gateToken,
        CancellationToken stop)
    {
        while (true)
        {
            try
            {
                await Task.Delay(SnapshotDecisionGateContext.RenewInterval, stop).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return true;
            }

            for (var i = 0; i < registries.Length; i++)
            {
                if (!await TxRegistryFanOut.RenewCaptureGateAsync(
                        grainFactory, registries[i], highWaters[i], gateToken, SnapshotDecisionGateContext.Lease)
                        .ConfigureAwait(false))
                {
                    return false;
                }
            }
        }
    }

    /// <summary>
    /// Polls every set tree's registry until no cross-tree saga is in-flight,
    /// returning the per-tree registration epoch observed at that drained moment,
    /// the peak number of in-flight sagas waited on, and the total wait. Throws
    /// <see cref="LatticeBackupCrossTreeFenceException"/> if the sagas do not
    /// drain within <see cref="LatticeBackupOptions.CrossTreeFenceDrainTimeout"/>.
    /// </summary>
    private static async Task<(long[] EpochBefore, int Drained, TimeSpan Waited)> DrainCrossTreeInFlightAsync(
        IGrainFactory grainFactory,
        string[] registries,
        LatticeBackupOptions options,
        CancellationToken cancellationToken)
    {
        var sw = Stopwatch.StartNew();
        var epoch = new long[registries.Length];
        var peakInFlight = 0;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var totalInFlight = 0;
            for (var i = 0; i < registries.Length; i++)
            {
                var obs = await TxRegistryFanOut.ObserveCrossTreeInFlightAsync(
                    grainFactory, registries[i]).ConfigureAwait(false);
                epoch[i] = obs.RegistrationEpoch;
                totalInFlight += obs.InFlightCount;
            }

            if (totalInFlight > peakInFlight)
            {
                peakInFlight = totalInFlight;
            }

            if (CrossTreeFenceWindow.IsDrained(totalInFlight))
            {
                return (epoch, peakInFlight, sw.Elapsed);
            }

            if (sw.Elapsed >= options.CrossTreeFenceDrainTimeout)
            {
                throw new LatticeBackupCrossTreeFenceException(
                    $"Timed out after {options.CrossTreeFenceDrainTimeout.TotalMilliseconds}ms waiting for "
                    + $"{totalInFlight} in-flight cross-tree atomic saga(s) touching the backup set to drain. "
                    + $"Retry when the set is quieter or raise {nameof(LatticeBackupOptions.CrossTreeFenceDrainTimeout)}.");
            }

            await Task.Delay(options.CrossTreeFencePollInterval, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Builds the set manifest from the ordered member results. For a set that
    /// records durable membership the set id is the content address (lowercase hex
    /// SHA-256) of the newline-joined member backup ids, so a set of identical
    /// members registers the same set id. A single-member set gets a <c>null</c>
    /// id: <see cref="StampSetMembershipAsync"/> deliberately leaves it unstamped,
    /// so an id minted for it would be a phantom - it would match no catalog row,
    /// resolve to no member trees, and silently return nothing to a consumer
    /// grouping catalog rows by it. Both halves of that decision are governed by
    /// <see cref="BackupSetIdentity.RecordsMembership"/>.
    /// </summary>
    private static BackupSetManifest BuildSetManifest(
        string name,
        IReadOnlyList<LatticeBackupCaptureResult> members,
        bool crossTreeConsistent,
        BackupSetFence? fence)
    {
        var memberIds = new List<string>(members.Count);
        foreach (var member in members)
        {
            memberIds.Add(member.BackupId);
        }

        var setId = BackupSetIdentity.RecordsMembership(memberIds.Count)
            ? BackupSetIdentity.Compute(memberIds)
            : null;

        return new BackupSetManifest(
            setId,
            name,
            DateTimeOffset.UtcNow,
            crossTreeConsistent,
            fence,
            memberIds);
    }

    /// <summary>
    /// Stamps each member of a multi-tree set with the set's id and name,
    /// re-writes the stamped manifest to the sink, and registers its catalog row -
    /// the member's first and only registration (issue #5449) - so a catalog
    /// consumer can group the set's
    /// per-tree members into one logical entry from a first-class fact rather than
    /// inferring the grouping from the backup name. A single-member set is left
    /// unstamped: it is indistinguishable from a plain backup and lists as one.
    /// The decision keys off the minted set id rather than re-deriving the member
    /// threshold, so the stamp and the id can never disagree: exactly the sets
    /// <see cref="BuildSetManifest"/> identified are the sets stamped.
    /// </summary>
    private async Task<IReadOnlyList<LatticeBackupCaptureResult>> StampSetMembershipAsync(
        BackupSetManifest setManifest,
        IReadOnlyList<LatticeBackupCaptureResult> members,
        List<LatticeBackupCaptureResult> unregistered,
        CancellationToken cancellationToken)
    {
        if (setManifest.SetId is not { } setId)
        {
            return members;
        }

        var stamped = new List<LatticeBackupCaptureResult>(members.Count);
        foreach (var member in members)
        {
            var manifest = member.Manifest with { SetId = setId, SetName = setManifest.Name, SetCreatedAtUtc = setManifest.CreatedAtUtc };
            manifest = await _publicationGate.RegisterAsync(manifest, cancellationToken).ConfigureAwait(false);
            unregistered.Remove(member);
            stamped.Add(new LatticeBackupCaptureResult(member.BackupId, manifest));
        }

        return stamped;
    }

    /// <summary>
    /// Resolves the declared per-tree merge mode into the backup's coarse merge
    /// label. Merge mode is declared per tree (for replication) rather than stored
    /// per key: a replicated tree that declares any CRDT mode captures as
    /// <see cref="BackupKeyMergeMode.Crdt"/>, while a last-writer-wins or
    /// non-replicated (local-only) tree captures as
    /// <see cref="BackupKeyMergeMode.LastWriterWins"/>.
    /// </summary>
    private BackupKeyMergeMode ResolveTreeMergeMode(string treeId) =>
        mergeModeResolver.Resolve(treeId) is { } declaredMode and not LatticeMergeMode.LwwRegister
            ? BackupKeyMergeMode.Crdt
            : BackupKeyMergeMode.LastWriterWins;

    /// <summary>
    /// Captures one tree's full backup for the given scope and page size: the
    /// shared body behind both <see cref="CaptureAsync"/> and each member of a
    /// non-fenced <see cref="CaptureSetAsync"/>. Pins the tree's point-in-time
    /// snapshot (<see cref="PinTreeAsync"/>) and drains it at once
    /// (<see cref="DrainPinnedAsync"/>).
    /// </summary>
    private async Task<LatticeBackupCaptureResult> CaptureTreeAsync(
        string name,
        BackupScopeSelector scope,
        int pageSize,
        CancellationToken cancellationToken,
        bool register = true)
    {
        var pinned = await PinTreeAsync(scope, cancellationToken).ConfigureAwait(false);
        return await DrainPinnedAsync(pinned, name, pageSize, register, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The first half of a full capture: authorizes the scope, charges the
    /// capture, enforces the snapshot size gate, records the WAL head frontier,
    /// and opens the point-in-time snapshot cursor that fixes the capture's cut.
    /// Everything the backup will hold is decided here: the snapshot freezes its
    /// per-shard baselines, and resolves every pending saga against the ambient
    /// saga decision gate, when it opens. The returned pin owns the open cursor;
    /// <see cref="DrainPinnedAsync"/> or <see cref="ReleasePinAsync"/> closes it.
    /// </summary>
    private async Task<PinnedTree> PinTreeAsync(BackupScopeSelector scope, CancellationToken cancellationToken)
    {
        var prepared = await PrepareTreeAsync(scope, cancellationToken).ConfigureAwait(false);
        return await OpenPinAsync(prepared, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The preparatory half of <see cref="PinTreeAsync"/>: authorizes the scope,
    /// charges the capture, enforces the snapshot size gate, and records the WAL
    /// head frontier - everything that must precede the snapshot open but need not
    /// coincide with it. A cross-tree-consistent set prepares every member before
    /// it fences, so none of these round trips is paid while the set's decision
    /// gate is held.
    /// </summary>
    private async Task<PreparedTree> PrepareTreeAsync(BackupScopeSelector scope, CancellationToken cancellationToken)
    {
        var treeId = scope.TreeId;
        var stopwatch = Stopwatch.StartNew();
        try
        {
            // Fail-closed authorization before anything else is touched.
            await authorizer.AuthorizeBackupAsync(scope, cancellationToken).ConfigureAwait(false);

            // Then, and only then, charge the capture against the tenant's budget.
            ThrowIfCaptureNotAdmitted(treeId);

            var (startInclusive, endExclusive) = BackupScopeRange.Resolve(scope);
            var lattice = grainFactory.GetGrain<ILattice>(treeId);
            var options = optionsMonitor.Get(treeId);

            // Fail-fast size gate: read the in-scope live entry count from the
            // shard-root push-up aggregate and reject up front - before a snapshot
            // is opened - when the scope would exceed the per-shard replay budget, so
            // a doomed capture never pins a baseline.
            // The count is a read of the settled shard-root aggregate, so a transient
            // timeout is retried rather than ending the capture (#6374).
            var inScopeCount = await BackupCaptureTransientRetry.RunAsync(
                () => lattice.CountAsync(startInclusive, endExclusive, cancellationToken),
                logger,
                nameof(ILattice.CountAsync),
                cancellationToken).ConfigureAwait(false);
            if (inScopeCount > options.MaxSnapshotReplayEntries)
            {
                throw new LatticeSnapshotReplayBudgetExceededException(
                    $"The backup scope holds {inScopeCount} entries, which exceeds the configured "
                    + $"snapshot replay budget of {options.MaxSnapshotReplayEntries} "
                    + $"({nameof(LatticeOptions.MaxSnapshotReplayEntries)}). Narrow the scope or raise the budget.");
            }

            // Capture the per-partition WAL head frontier BEFORE opening the snapshot
            // cursor so a later incremental resumes its forward WAL read from exactly
            // this cut. Any entry that lands between this read and the snapshot freeze
            // is re-read forward by the increment (a benign last-writer-wins overlap)
            // rather than lost.
            // The copy is read before them. The tree can move before the snapshot opens, so the
            // manifest names this copy only if the snapshot was taken from it (issue #7110).
            var log = await ResolveLogAsync(treeId).ConfigureAwait(false);
            var walPartitionOffsets = await CaptureWalHeadsAsync(log.TreeId, cancellationToken).ConfigureAwait(false);
            return new PreparedTree(scope, lattice, log, walPartitionOffsets, inScopeCount, stopwatch.Elapsed);
        }
        catch (Exception ex) when (LatticeBackupMetrics.EmitCaptureFailure(
            BackupKind.Full, LatticeBackupMetrics.PhaseSnapshotOpen, ex))
        {
            // The filter records the failure metric and returns false, so this
            // catch never runs and the original exception propagates unchanged.
            throw;
        }
    }

    /// <summary>
    /// The opening half of <see cref="PinTreeAsync"/>: opens the point-in-time
    /// snapshot cursor that fixes the capture's cut. Everything the backup will
    /// hold is decided here: the snapshot freezes its per-shard baselines, and
    /// resolves every pending saga against the ambient saga decision gate, when it
    /// opens. The returned pin owns the open cursor;
    /// <see cref="DrainPinnedAsync"/> or <see cref="ReleasePinAsync"/> closes it.
    /// </summary>
    private async Task<PinnedTree> OpenPinAsync(PreparedTree prepared, CancellationToken cancellationToken)
    {
        var scope = prepared.Scope;
        var treeId = scope.TreeId;
        var lattice = prepared.Lattice;
        var stopwatch = Stopwatch.StartNew();
        try
        {
            var (startInclusive, endExclusive) = BackupScopeRange.Resolve(scope);

            // Open the point-in-time cut through the public snapshot cursor surface;
            // this consults the core shedding / budget policy and surfaces
            // LatticeSaturatedException / LatticeCursorSnapshotExpiredException for us.
            var cursorId = await lattice
                .OpenSnapshotEntryCursorAsync(startInclusive, endExclusive, reverse: false, cancellationToken)
                .ConfigureAwait(false);

            var cursor = grainFactory.GetGrain<ILatticeCursorGrain>($"{treeId}/{cursorId}");
            try
            {
                var coordinate = await AwaitSnapshotCoordinateAsync(cursor, cursorId, cancellationToken)
                    .ConfigureAwait(false);
                return new PinnedTree(
                    scope, lattice, cursorId, cursor, coordinate, prepared.Log, prepared.WalPartitionOffsets,
                    prepared.InScopeCount, prepared.PrepareElapsed + stopwatch.Elapsed);
            }
            catch
            {
                await TryCloseCursorAsync(lattice, cursorId, treeId).ConfigureAwait(false);
                throw;
            }
        }
        catch (Exception ex) when (LatticeBackupMetrics.EmitCaptureFailure(
            BackupKind.Full, LatticeBackupMetrics.PhaseSnapshotOpen, ex))
        {
            // The filter records the failure metric and returns false, so this
            // catch never runs and the original exception propagates unchanged.
            throw;
        }
    }

    /// <summary>
    /// Polls the cursor until its deferred snapshot open (#6446) captures the
    /// coordinate. Each poll is bounded server-side; the loop as a whole is bounded
    /// by the server's own prepare lifetime plus one read wait, and a poll that
    /// answers "pending" without consuming its server-side wait is backed off
    /// rather than re-issued immediately. Exceeding the bound fails closed with a
    /// <see cref="TimeoutException"/>, which the caller turns into a closed cursor.
    /// </summary>
    internal static async Task<LatticeSnapshotCoordinate> AwaitSnapshotCoordinateAsync(
        ILatticeCursorGrain cursor,
        string cursorId,
        CancellationToken cancellationToken,
        TimeSpan? ceiling = null,
        TimeSpan? minimumPollInterval = null)
    {
        var limit = ceiling ?? SnapshotCoordinateCeiling;
        var minimum = minimumPollInterval ?? SnapshotCoordinateMinimumPollInterval;
        var stopwatch = Stopwatch.StartNew();
        while (true)
        {
            var pollStarted = stopwatch.Elapsed;
            var captured = await cursor.TryGetSnapshotCoordinateAsync().ConfigureAwait(false);
            if (captured is { } coordinate)
            {
                return coordinate;
            }

            cancellationToken.ThrowIfCancellationRequested();
            if (stopwatch.Elapsed >= limit)
            {
                throw new TimeoutException(
                    $"The snapshot coordinate for cursor '{cursorId}' was not captured within {limit}.");
            }

            var pollElapsed = stopwatch.Elapsed - pollStarted;
            if (pollElapsed < minimum)
            {
                await Task.Delay(minimum - pollElapsed, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// The longest a capture waits for a deferred snapshot open: the server-side
    /// prepare lifetime plus one pending-read wait.
    /// </summary>
    internal static readonly TimeSpan SnapshotCoordinateCeiling =
        TimeSpan.Parse(ISystemLattice.SnapshotPrepareResponseTimeout, CultureInfo.InvariantCulture)
        + LatticeCursorGrain.DefaultPendingOpenReadWait;

    /// <summary>
    /// The minimum spacing between coordinate polls, so a "pending" answer that
    /// returns immediately does not become a hot spin.
    /// </summary>
    internal static readonly TimeSpan SnapshotCoordinateMinimumPollInterval = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// The second half of a full capture: streams the pinned snapshot to the sink,
    /// builds and publishes the manifest, then releases the snapshot - evicting its
    /// in-memory leaves before closing the cursor, so a drained tree holds no
    /// memory while the next one is captured. Always closes the pin.
    /// </summary>
    private async Task<LatticeBackupCaptureResult> DrainPinnedAsync(
        PinnedTree pinned,
        string name,
        int pageSize,
        bool register,
        CancellationToken cancellationToken)
    {
        var scope = pinned.Scope;
        var treeId = scope.TreeId;
        var lattice = pinned.Lattice;
        var stopwatch = Stopwatch.StartNew();
        var (startInclusive, endExclusive) = BackupScopeRange.Resolve(scope);

        // Capture-failure phase tracker: advanced as the capture progresses so the
        // failure filter tags the counter with the phase the fault surfaced in.
        var phase = LatticeBackupMetrics.PhaseExport;
        try
        {
            try
            {
                // Tracked-operation progress (#4122): null outside a tracked operation, so
                // an untracked capture pays one null check. A set capture suppresses it
                // around its members so a member cannot overwrite the set-level phase.
                var progress = LatticeOperationProgress.Current;
                if (progress is not null)
                {
                    await progress.ReportAsync(
                        BackupOperationPhases.Capturing, 0, pinned.InScopeCount, BackupOperationUnits.Entries).ConfigureAwait(false);
                }

                var cursor = pinned.Cursor;
                var coordinate = pinned.Coordinate;
                var createdAtUtc = DateTimeOffset.UtcNow;
                var artifactId = BuildArtifactId(scope, createdAtUtc);

                // Stream the raw-entry pages to the sink while the collector records
                // per-key descriptors, the content digest, the byte length, and the
                // chunk count. WriteArtifactAsync fully drains the enumerable, so the
                // collector is complete once it returns.
                var collector = new RawEntryCollector(serializer, ResolveTreeMergeMode(treeId), logger);
                var stream = collector.StreamAsync(cursor, pageSize, cancellationToken);
                if (progress is not null)
                {
                    stream = ReportCapturedAsync(stream, collector, progress, pinned.InScopeCount, cancellationToken);
                }

                await sink.WriteArtifactAsync(
                    artifactId,
                    stream,
                    cancellationToken).ConfigureAwait(false);

                // The manifest id is the content address of the streamed payload, so a
                // capture that produced identical bytes republishes the same backup.
                // The publish below resolves the final id: scope-qualified when the bare
                // one belongs to a backup of another scope (issue #5620).
                var backupId = BackupIdentity.Full(collector.ContentHash);

                var topology = await BuildTopologyAsync(lattice, startInclusive, endExclusive, cancellationToken, logger)
                    .ConfigureAwait(false);
                var consistencyCut = BuildConsistencyCut(
                    coordinate, collector.HighestHlc, collector.PerOriginHighWater, pinned.WalPartitionOffsets);

                // Offsets of one copy and rows of another carry no increment, not even once the tree is
                // back on the first copy. Without a name the next increment becomes a full backup.
                if (string.Equals(coordinate.PhysicalTreeId, pinned.Log.TreeId, StringComparison.Ordinal))
                {
                    consistencyCut = consistencyCut with { WalTreeId = pinned.Log.TreeId, WalTreeLineage = pinned.Log.Lineage };
                }

                var provenance = BuildProvenance(collector.PerOriginHighWater);

                // An empty provenance is expected on a local-only tree and alarming on a
                // replicated one, and the two are indistinguishable from the manifest
                // alone. State which one this was, so an absence is never read as a
                // silent loss of origin attribution (#2621).
                if (provenance.Count == 0 && collector.UnstampedOriginEntryCount > 0)
                {
                    logger.LogInformation(
                        "Backup capture for tree {TreeId} recorded no origin provenance: all {UnstampedCount} captured entries were locally authored (no origin stamp). This is expected for a single-cluster tree.",
                        treeId,
                        collector.UnstampedOriginEntryCount);
                }

                var contentDescriptor = new BackupContentDescriptor(
                    artifactId,
                    collector.ContentHash,
                    collector.ByteLength,
                    collector.ChunkCount,
                    scope);

                var manifest = new BackupManifest(
                    id: backupId,
                    name: name,
                    createdAtUtc: createdAtUtc,
                    kind: BackupKind.Full,
                    scope: scope,
                    consistencyCut: consistencyCut,
                    topology: topology,
                    structuralDigest: ComputeStructuralDigest(topology.ShardRootDigests),
                    keyDescriptors: collector.KeyDescriptors,
                    contentDescriptors: new[] { contentDescriptor },
                    provenance: provenance,
                    baseBackupId: null,
                    compressionDictionary: null,
                    capturingClusterId: _capturingClusterId);

                if (progress is not null)
                {
                    await progress.ReportAsync(BackupOperationPhases.Cataloguing).ConfigureAwait(false);
                }

                // Written and registered through the scope's per-id hold, so a
                // republish never interleaves with a retention pass, a delete or
                // another publish of the same id (issue #5418).
                phase = register ? LatticeBackupMetrics.PhaseManifestCommit : LatticeBackupMetrics.PhaseSinkWrite;
                manifest = await _publicationGate.PublishFullAsync(manifest, register, cancellationToken)
                    .ConfigureAwait(false);
                backupId = manifest.Id;

                LatticeBackupMetrics.RecordCaptureSuccess(
                    manifest,
                    (pinned.PinElapsed + stopwatch.Elapsed).TotalMilliseconds,
                    collector.ByteLength,
                    manifest.ContentDescriptors.Count,
                    collector.KeyDescriptors.Count);

                logger.LogInformation(
                    "Captured full backup {BackupId} of tree {TreeId} ({KeyCount} keys, {ByteLength} bytes) at cut wal={WalSequence} hlc={HlcTimestamp}.",
                    backupId, treeId, collector.KeyDescriptors.Count, collector.ByteLength,
                    consistencyCut.WalSequence, consistencyCut.HlcTimestamp);

                return new LatticeBackupCaptureResult(backupId, manifest);
            }
            finally
            {
                // Release the pinned snapshot even when the capture fails partway.
                await ReleasePinAsync(pinned).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (LatticeBackupMetrics.EmitCaptureFailure(BackupKind.Full, phase, ex))
        {
            // The filter records the failure metric and returns false, so this
            // catch never runs and the original exception propagates unchanged.
            throw;
        }
    }

    /// <summary>
    /// Releases a pinned snapshot: evicts its in-memory snapshot leaves (best
    /// effort - they would otherwise linger until the runtime collects them) and
    /// closes the cursor, which deletes any durable baseline the pin spilled.
    /// Never throws: it runs in the capture's <c>finally</c>, after a publish may
    /// already have succeeded, so a failed close must not turn a published backup
    /// into a reported failure (#6356). A cursor the close could not reach is
    /// reclaimed by its idle TTL, which also releases its pin.
    /// </summary>
    private async Task ReleasePinAsync(PinnedTree pinned)
    {
        try
        {
            await pinned.Cursor.EvictSnapshotLeavesAsync(persist: false).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "Backup capture of tree {TreeId}: evicting the snapshot leaves before close failed; they are collected when idle.",
                pinned.Scope.TreeId);
        }

        await TryCloseCursorAsync(pinned.Lattice, pinned.CursorId, pinned.Scope.TreeId).ConfigureAwait(false);
    }

    /// <summary>
    /// Best-effort cursor close used on every capture cleanup path. A failure is
    /// logged and swallowed so it can neither mask the capture's own outcome nor
    /// replace the exception already propagating; the cursor's idle TTL reclaims a
    /// cursor (and its snapshot pin) the close could not reach.
    /// </summary>
    private async Task TryCloseCursorAsync(ILattice lattice, string cursorId, string treeId)
    {
        try
        {
            await lattice.CloseCursorAsync(cursorId, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Backup capture of tree {TreeId}: closing snapshot cursor {CursorId} failed; its idle TTL reclaims it.",
                treeId, cursorId);
        }
    }

    /// <summary>
    /// One member tree prepared for its snapshot open: authorized, admitted,
    /// size-checked, and with its WAL head frontier recorded.
    /// </summary>
    private sealed record PreparedTree(
        BackupScopeSelector Scope,
        ILattice Lattice,
        TreeLog Log,
        IReadOnlyDictionary<int, long> WalPartitionOffsets,
        long InScopeCount,
        TimeSpan PrepareElapsed);

    /// <summary>
    /// One member tree's point-in-time snapshot, pinned and not yet drained.
    /// </summary>
    private sealed record PinnedTree(
        BackupScopeSelector Scope,
        ILattice Lattice,
        string CursorId,
        ILatticeCursorGrain Cursor,
        LatticeSnapshotCoordinate Coordinate,
        TreeLog Log,
        IReadOnlyDictionary<int, long> WalPartitionOffsets,
        long InScopeCount,
        TimeSpan PinElapsed)
    {
        /// <summary>Whether the pin's baselines were spilled to the durable store and its leaves evicted.</summary>
        public bool Spilled { get; set; }
    }

    /// <summary>
    /// Passes a capture's serialized pages through unchanged, reporting the entries
    /// streamed so far after each page reaches the sink.
    /// </summary>
    private static async IAsyncEnumerable<ReadOnlyMemory<byte>> ReportCapturedAsync(
        IAsyncEnumerable<ReadOnlyMemory<byte>> pages,
        RawEntryCollector collector,
        ILatticeOperationProgress progress,
        long inScopeCount,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (var page in pages.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            yield return page;
            await progress.ReportAsync(
                BackupOperationPhases.Capturing,
                collector.KeyDescriptors.Count,
                inScopeCount,
                BackupOperationUnits.Entries).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Captures every member of a set in scope order, reporting one unit per
    /// member. Member captures run with the ambient progress suppressed, so a
    /// member's own entry counts never overwrite the set-level phase. A member of
    /// a set that records membership is captured with its catalog row deferred to
    /// <see cref="StampSetMembershipAsync"/> and added to <paramref name="unregistered"/>.
    /// </summary>
    private async Task<List<LatticeBackupCaptureResult>> CaptureMembersAsync(
        LatticeBackupSetCaptureRequest request,
        List<LatticeBackupCaptureResult> unregistered,
        CancellationToken cancellationToken)
    {
        var scopes = request.Scopes;
        var deferRegistration = BackupSetIdentity.RecordsMembership(scopes.Count);
        var progress = LatticeOperationProgress.Current;
        if (progress is not null)
        {
            await progress.ReportAsync(
                BackupOperationPhases.CapturingMembers, 0, scopes.Count, BackupOperationUnits.Members).ConfigureAwait(false);
        }

        var members = new List<LatticeBackupCaptureResult>(scopes.Count);
        using (LatticeOperationProgress.Enter(null))
        {
            foreach (var scope in scopes)
            {
                var member = await CaptureTreeAsync(
                        request.Name, scope, request.PageSize, cancellationToken, register: !deferRegistration)
                    .ConfigureAwait(false);
                if (deferRegistration)
                {
                    unregistered.Add(member);
                }

                members.Add(member);
                if (progress is not null)
                {
                    await progress.ReportAsync(
                        BackupOperationPhases.CapturingMembers,
                        members.Count,
                        scopes.Count,
                        BackupOperationUnits.Members).ConfigureAwait(false);
                }
            }
        }

        return members;
    }

    /// <summary>
    /// Pins every member of a cross-tree-consistent set under the set's saga
    /// decision gate, in scope order, adding each pin to <paramref name="pins"/>
    /// as it opens so the caller can release whatever was pinned if a later open
    /// faults. Reports one <see cref="BackupOperationPhases.CapturingMembers"/>
    /// unit per pinned member. Keeps the members' frozen baselines in memory
    /// while they fit <see cref="LatticeBackupOptions.CrossTreeSetPinnedEntryBudget"/>,
    /// and spills a member that takes the total past it - persisting its
    /// baselines and evicting its snapshot leaves - before the next one opens, so
    /// a large estate never holds every tree in memory at once.
    /// </summary>
    private async Task PinMembersAsync(
        IReadOnlyList<PreparedTree> prepared,
        List<PinnedTree> pins,
        LatticeBackupOptions options,
        CancellationToken cancellationToken)
    {
        var progress = LatticeOperationProgress.Current;
        if (progress is not null)
        {
            await progress.ReportAsync(
                BackupOperationPhases.CapturingMembers, 0, prepared.Count, BackupOperationUnits.Members).ConfigureAwait(false);
        }

        long inMemory = 0;
        using (LatticeOperationProgress.Enter(null))
        {
            foreach (var member in prepared)
            {
                var pin = await OpenPinAsync(member, cancellationToken).ConfigureAwait(false);
                pins.Add(pin);
                inMemory += pin.InScopeCount;
                if (inMemory > options.CrossTreeSetPinnedEntryBudget)
                {
                    await SpillPinAsync(pin).ConfigureAwait(false);
                    inMemory -= pin.InScopeCount;
                }

                if (progress is not null)
                {
                    await progress.ReportAsync(
                        BackupOperationPhases.CapturingMembers,
                        pins.Count,
                        prepared.Count,
                        BackupOperationUnits.Members).ConfigureAwait(false);
                }
            }
        }
    }

    /// <summary>
    /// Drains the pinned members of an accepted cross-tree-consistent set, after
    /// its gate has been released. Every member still held in memory is spilled
    /// first, so no member's in-memory snapshot can be collected while it waits
    /// its turn; then the members are written one at a time, each released as
    /// soon as it is written, while a background keep-alive slides the TTLs of
    /// the members still queued. Each pin is removed from <paramref name="pins"/>
    /// once it has been drained (and so closed). Reports one
    /// <see cref="BackupOperationPhases.WritingMembers"/> unit per member.
    /// </summary>
    private async Task<List<LatticeBackupCaptureResult>> WritePinnedMembersAsync(
        LatticeBackupSetCaptureRequest request,
        List<PinnedTree> pins,
        List<LatticeBackupCaptureResult> unregistered,
        CancellationToken cancellationToken)
    {
        var total = pins.Count;
        var deferRegistration = BackupSetIdentity.RecordsMembership(total);
        var progress = LatticeOperationProgress.Current;
        if (progress is not null)
        {
            await progress.ReportAsync(
                BackupOperationPhases.WritingMembers, 0, total, BackupOperationUnits.Members).ConfigureAwait(false);
        }

        foreach (var pin in pins)
        {
            if (!pin.Spilled)
            {
                await SpillPinAsync(pin).ConfigureAwait(false);
            }
        }

        var members = new List<LatticeBackupCaptureResult>(total);
        using var keepAliveStop = new CancellationTokenSource();
        var keepAlive = KeepPinsAliveAsync(pins, keepAliveStop.Token);
        try
        {
            using (LatticeOperationProgress.Enter(null))
            {
                while (pins.Count > 0)
                {
                    var pin = pins[0];
                    LatticeBackupCaptureResult member;
                    try
                    {
                        member = await DrainPinnedAsync(
                                pin, request.Name, request.PageSize, register: !deferRegistration, cancellationToken)
                            .ConfigureAwait(false);
                    }
                    finally
                    {
                        // Drained or not, the drain closed the pin.
                        lock (pins)
                        {
                            pins.RemoveAt(0);
                        }
                    }

                    if (deferRegistration)
                    {
                        unregistered.Add(member);
                    }

                    members.Add(member);
                    if (progress is not null)
                    {
                        await progress.ReportAsync(
                            BackupOperationPhases.WritingMembers,
                            members.Count,
                            total,
                            BackupOperationUnits.Members).ConfigureAwait(false);
                    }
                }
            }
        }
        finally
        {
            keepAliveStop.Cancel();
            await keepAlive.ConfigureAwait(false);
        }

        return members;
    }

    /// <summary>
    /// Spills one pin: persists its frozen baselines to the durable store and
    /// evicts its snapshot leaves, so it holds no memory and survives idle
    /// collection until it is drained. The baselines are flushed in slices of
    /// <see cref="SpillSliceShards"/> shards, one bounded call each, so a wide
    /// tree never needs a single call that outlasts the grain response timeout
    /// (issue #6378); the evict call then finds every leaf already durable and
    /// records the cursor's persisted marker as before.
    /// </summary>
    private async Task SpillPinAsync(PinnedTree pin)
    {
        var start = 0;
        int total;
        do
        {
            total = await pin.Cursor.PersistSnapshotBaselineSliceAsync(start, SpillSliceShards).ConfigureAwait(false);
            start += SpillSliceShards;
        }
        while (start < total);

        await pin.Cursor.EvictSnapshotLeavesAsync(persist: true).ConfigureAwait(false);
        pin.Spilled = true;
        logger.LogDebug(
            "Backup set capture: spilled the pinned snapshot of tree {TreeId} ({EntryCount} entries) to the durable baseline store.",
            pin.Scope.TreeId,
            pin.InScopeCount);
    }

    /// <summary>
    /// Slides the TTLs of the pins still queued for draining every third of the
    /// shortest of their trees' <see cref="LatticeOptions.SnapshotBaselineTtl"/>
    /// and <see cref="LatticeOptions.CursorIdleTtl"/> (at least once a minute), so
    /// a member waiting behind a long drain is never reclaimed by a leak guard.
    /// Best effort: a failed touch is retried at the next tick, and a pin that is
    /// lost surfaces as an explicit failure when it is drained.
    /// </summary>
    private async Task KeepPinsAliveAsync(List<PinnedTree> pins, CancellationToken stop)
    {
        var interval = Timeout.InfiniteTimeSpan;
        lock (pins)
        {
            foreach (var pin in pins)
            {
                var treeOptions = optionsMonitor.Get(pin.Scope.TreeId);
                foreach (var ttl in new[] { treeOptions.SnapshotBaselineTtl, treeOptions.CursorIdleTtl })
                {
                    if (ttl > TimeSpan.Zero && (interval == Timeout.InfiniteTimeSpan || ttl < interval))
                    {
                        interval = ttl;
                    }
                }
            }
        }

        if (interval == Timeout.InfiniteTimeSpan)
        {
            return;
        }

        interval = TimeSpan.FromTicks(Math.Max(TimeSpan.FromMinutes(1).Ticks, interval.Ticks / 3));
        while (true)
        {
            try
            {
                await Task.Delay(interval, stop).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            PinnedTree[] queued;
            lock (pins)
            {
                // The head is being drained, which slides its own TTLs.
                queued = pins.Skip(1).ToArray();
            }

            foreach (var pin in queued)
            {
                try
                {
                    await pin.Cursor.TouchSnapshotAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    logger.LogWarning(
                        ex,
                        "Backup set capture: keeping the pinned snapshot of tree {TreeId} alive failed; retrying at the next tick.",
                        pin.Scope.TreeId);
                }
            }
        }
    }

    /// <summary>
    /// Closes every pin still in <paramref name="pins"/>: the attempt was
    /// discarded, faulted or cancelled before they were drained. Best effort per
    /// pin - one failed close does not strand the others, and a pin that cannot
    /// be closed is reclaimed by its cursor's idle TTL.
    /// </summary>
    private async Task ReleasePinsAsync(List<PinnedTree> pins)
    {
        PinnedTree[] remaining;
        lock (pins)
        {
            remaining = pins.ToArray();
            pins.Clear();
        }

        foreach (var pin in remaining)
        {
            try
            {
                await ReleasePinAsync(pin).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "Backup set capture: closing the pinned snapshot of tree {TreeId} failed; its cursor's idle TTL reclaims it.",
                    pin.Scope.TreeId);
            }
        }
    }

    /// <summary>
    /// Builds a per-capture, ASCII, separator-free artifact id. It is unique per
    /// capture, and the manifest id is derived from it and the payload digest
    /// after streaming (<see cref="BackupIdentity"/>), so it is unique too.
    /// </summary>
    private static string BuildArtifactId(BackupScopeSelector scope, DateTimeOffset createdAtUtc) =>
        $"{scope.TreeId}-{scope.Kind}-{createdAtUtc.UtcTicks}-{Guid.NewGuid():N}";

    /// <summary>
    /// Maps the per-shard snapshot coordinate into the manifest consistency cut:
    /// the WAL sequence floor is the maximum captured per-shard head and the HLC
    /// frontier is the highest HLC stamp over the captured entries (or the
    /// registry-snapshot anchor, should that ever be the later of the two). A
    /// per-origin frontier is carried only when the captured entries name at
    /// least one origin.
    /// <para>
    /// The registry-snapshot anchor alone is not a frontier: the core records it
    /// as <see cref="HybridLogicalClock.Zero"/>, so a cut built from it alone
    /// stamped every full backup at HLC 0, left the first incremental on it
    /// draining with no WAL pin, and let a chain whose increments saw no writes
    /// carry that 0 forward (issue #3758). The captured entries' high-water is the
    /// same measure an incremental cut uses, so a chain's frontier is comparable
    /// end to end.
    /// </para>
    /// </summary>
    private static BackupConsistencyCut BuildConsistencyCut(
        LatticeSnapshotCoordinate coordinate,
        HybridLogicalClock capturedHighestHlc,
        IReadOnlyDictionary<string, long> perOriginHighWater,
        IReadOnlyDictionary<int, long> walPartitionOffsets)
    {
        long walSequence = 0;
        foreach (var offset in coordinate.PerShardWalOffsets.Values)
        {
            if (offset > walSequence)
            {
                walSequence = offset;
            }
        }

        var hlcTimestamp = BackupChainFrontier.FullCut(
            coordinate.RegistrySnapshotHlc.WallClockTicks,
            capturedHighestHlc.WallClockTicks);

        var perOriginFrontier = perOriginHighWater.Count > 0
            ? new Dictionary<string, long>(perOriginHighWater)
            : null;

        // The sagas the snapshot held pre-saga because they were undecided at its
        // gate: an incremental layered on this capture looks each one up (#4589).
        return new BackupConsistencyCut(
            walSequence, hlcTimestamp, perOriginFrontier, walPartitionOffsets,
            coordinate.UndecidedSagaIds ?? Array.Empty<Guid>());
    }

    /// <summary>The write-ahead log a tree writes to: that of its present physical copy.</summary>
    /// <param name="TreeId">The physical copy's id.</param>
    /// <param name="Lineage">The registration of that copy. A copy that is built again under the same id gets another one.</param>
    private readonly record struct TreeLog(string TreeId, Guid? Lineage)
    {
        /// <summary>Whether the offsets of <paramref name="cut"/> are known to belong to this log.</summary>
        public bool IsThatOf(BackupConsistencyCut cut) =>
            string.Equals(cut.WalTreeId, TreeId, StringComparison.Ordinal) && cut.WalTreeLineage == Lineage;
    }

    /// <summary>
    /// The log <paramref name="treeId"/> writes to now. Only the log is a physical copy's own: the
    /// decisions of atomic writes, the merge mode and the origin belong to the logical tree.
    /// </summary>
    private async Task<TreeLog> ResolveLogAsync(string treeId)
    {
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal)) return new TreeLog(treeId, null);
        var physicalTreeId = await optionsResolver.RegistryReads.ResolveAsync(treeId).ConfigureAwait(false);
        var entry = await optionsResolver.RegistryReads.GetEntryAsync(physicalTreeId).ConfigureAwait(false);
        return new TreeLog(physicalTreeId, entry?.Lineage);
    }

    /// <summary>
    /// A chain ends on the log <paramref name="walTreeId"/>, so nothing holds the log for its held-back
    /// atomic writes any more. If the tree has left that copy, no later increment reads its log, and the
    /// consumer goes, too.
    /// </summary>
    private Task ReleaseLogAsync(string walTreeId, string presentTreeId, string consumerId, CancellationToken cancellationToken) =>
        string.Equals(walTreeId, presentTreeId, StringComparison.Ordinal)
            ? cursorRegistry.ReportCursorAsync(walTreeId, consumerId, HybridLogicalClock.Zero, blockedAtHlc: null, cancellationToken)
            : cursorRegistry.UnregisterAsync(walTreeId, consumerId, cancellationToken);

    /// <summary>
    /// Reads the current per-partition WAL head (next-to-assign offset) for every
    /// partition of the physical copy <paramref name="treeId"/>. Recorded on a full capture so a
    /// later incremental resumes its forward read from exactly this frontier.
    /// <para>
    /// Each probe reads a <b>distinct</b> partition and mutates nothing, so the
    /// frontier the walk produces does not depend on the order the heads come back
    /// in - only on which partition each belongs to, which the slot index carries.
    /// The probes therefore overlap in bounded waves rather than costing one
    /// round-trip latency per partition.
    /// </para>
    /// </summary>
    private async Task<IReadOnlyDictionary<int, long>> CaptureWalHeadsAsync(
        string treeId,
        CancellationToken cancellationToken)
    {
        var partitions = await optionsResolver.GetWalPartitionsAsync(treeId).ConfigureAwait(false);
        var heads = new Dictionary<int, long>(Math.Max(0, partitions));
        if (partitions <= 0)
        {
            return heads;
        }

        // One partition has nothing to overlap: keep the direct await.
        if (partitions == 1)
        {
            heads[0] = await commitLogReader
                .GetHeadOffsetAsync(treeId, 0, cancellationToken)
                .ConfigureAwait(false);
            return heads;
        }

        var probed = await BoundedFanOut.RunAsync(
            partitions,
            BoundedFanOut.DefaultWidth,
            partition => commitLogReader.GetHeadOffsetAsync(treeId, partition, cancellationToken),
            cancellationToken).ConfigureAwait(false);

        for (var partition = 0; partition < probed.Length; partition++)
        {
            heads[partition] = probed[partition];
        }

        return heads;
    }

    /// <summary>
    /// Whether <paramref name="cut"/> was written before a capture recorded the atomic
    /// writes it held pre-saga because they were undecided (issue #4686). Every capture
    /// since records the set, empty included, so only a legacy manifest carries
    /// <see langword="null"/>; an increment cannot be layered on it saga-consistently.
    /// </summary>
    /// <param name="cut">The base backup's consistency cut.</param>
    /// <returns><see langword="true"/> when the base is a legacy manifest.</returns>
    internal static bool PredatesUndecidedSagaRecording(BackupConsistencyCut cut) =>
        cut.UndecidedSagaIds is null;

    /// <summary>
    /// Resolves the base backup's per-partition resume frontier: the recorded
    /// per-partition offsets when present, or a from-the-start frontier (offset
    /// <c>0</c> on every partition) for a legacy manifest captured before the field
    /// existed.
    /// </summary>
    private static IReadOnlyDictionary<int, long> ResolveBaseOffsets(
        BackupConsistencyCut cut,
        int partitions)
    {
        var offsets = new Dictionary<int, long>(partitions);
        var recorded = cut.WalPartitionOffsets;
        for (var partition = 0; partition < partitions; partition++)
        {
            offsets[partition] = recorded is not null && recorded.TryGetValue(partition, out var offset)
                ? offset
                : 0L;
        }

        return offsets;
    }

    /// <summary>
    /// Returns <c>true</c> when the WAL has been trimmed past the base resume point
    /// on any partition, so a forward delta cannot be emitted without a gap.
    /// </summary>
    private async Task<bool> HasFallenOffAsync(
        string treeId,
        int partitions,
        IReadOnlyDictionary<int, long> baseOffsets,
        CancellationToken cancellationToken)
    {
        for (var partition = 0; partition < partitions; partition++)
        {
            var resumeNext = baseOffsets.GetValueOrDefault(partition, 0L);
            if (resumeNext <= 0)
            {
                // Nothing was consumed from this partition at the base, so the
                // increment reads from the start and cannot have fallen off.
                continue;
            }

            var tail = await commitLogReader
                .GetTailOffsetAsync(treeId, partition, cancellationToken)
                .ConfigureAwait(false);
            if (tail > resumeNext)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Builds the incremental manifest's consistency cut: the new per-partition
    /// offset frontier reached by the drain, the highest consumed HLC as the
    /// frontier timestamp (never regressing below the base), the per-origin
    /// high-water of the delta, and the atomic writes the base held as undecided
    /// that are undecided still (issue #4589).
    /// </summary>
    private static BackupConsistencyCut BuildIncrementalCut(
        BackupConsistencyCut baseCut,
        IReadOnlyDictionary<int, long> newOffsets,
        HybridLogicalClock highestHlc,
        IReadOnlyDictionary<string, long> perOriginHighWater,
        IReadOnlyList<Guid> undecidedSagaIds)
    {
        long walSequence = 0;
        foreach (var offset in newOffsets.Values)
        {
            if (offset > walSequence)
            {
                walSequence = offset;
            }
        }

        // An increment with no intervening writes carries the base frontier
        // forward so the chain's timestamp never regresses.
        var hlcTimestamp = BackupChainFrontier.IncrementalCut(baseCut.HlcTimestamp, highestHlc.WallClockTicks);

        var perOriginFrontier = perOriginHighWater.Count > 0
            ? new Dictionary<string, long>(perOriginHighWater)
            : null;

        return new BackupConsistencyCut(walSequence, hlcTimestamp, perOriginFrontier, newOffsets, undecidedSagaIds);
    }

    /// <summary>The stable cursor-registry consumer id the backup engine pins the WAL under.</summary>
    private static string IncrementalConsumerId(string treeId) => $"backup:{treeId}";

    /// <summary>
    /// Builds the per-origin provenance list from the captured entries'
    /// per-origin causal high-water, in origin-id order. Empty for a
    /// single-origin (local-only) tree.
    /// <para>
    /// <b>Decision (#2621): a locally-authored entry on a host with no cluster
    /// identity contributes no per-origin provenance.</b> The core stamps such
    /// entries with <see cref="string.Empty"/> - see
    /// <c>DefaultLatticeOriginClusterIdResolver</c>, which returns
    /// <see cref="string.Empty"/> for every tree and documents that downstream
    /// consumers ignore it - so "unstamped" is a real state, not a corrupt one,
    /// and it is the state of every write on a deployment without the
    /// replication package.
    /// </para>
    /// <para>
    /// The alternative, synthesising a sentinel origin such as "local", was
    /// rejected. The core deliberately holds no local cluster identity
    /// (<c>TxRegistryGrain</c> and <c>LatticeGrain.ReplicationApply</c> both
    /// reason explicitly about why a comparison built on the resolver would
    /// "pass vacuously" on a non-replicated host), so inventing one here would
    /// put a fabricated id into a wire-format manifest, where it could collide
    /// with a real cluster genuinely named "local" and would split one tree's
    /// history across two origins the moment replication was configured.
    /// </para>
    /// <para>
    /// Nothing is lost by omitting it. For a single-origin tree the per-origin
    /// high-water is by definition the tree-wide high-water, which the manifest
    /// already records unconditionally as
    /// <see cref="BackupConsistencyCut.HlcTimestamp"/>. Incremental capture
    /// resumes from <see cref="BackupConsistencyCut.WalPartitionOffsets"/> via
    /// <c>ResolveBaseOffsets</c> and from that HLC pin - never from this
    /// list or from <see cref="BackupConsistencyCut.PerOriginFrontier"/>, both of
    /// which are descriptive metadata. Omitting an unstamped origin therefore
    /// cannot cost a resumption point.
    /// </para>
    /// </summary>
    private static IReadOnlyList<BackupOriginProvenance> BuildProvenance(
        IReadOnlyDictionary<string, long> perOriginHighWater)
    {
        if (perOriginHighWater.Count == 0)
        {
            return Array.Empty<BackupOriginProvenance>();
        }

        var provenance = new List<BackupOriginProvenance>(perOriginHighWater.Count);
        foreach (var originId in perOriginHighWater.Keys.OrderBy(k => k, StringComparer.Ordinal))
        {
            // Collectors normalize an unstamped origin to null and never key the
            // map by it, so an empty key here means a collector regression rather
            // than an ordinary local write. Fail with an attributable message: the
            // bare ArgumentException from the BackupOriginProvenance constructor
            // named only 'originId' and cost a production outage's worth of
            // diagnosis in #2621. Do NOT "fix" this by skipping the entry - a real
            // origin silently dropped from a successful backup is the failure mode
            // this guard exists to prevent.
            if (string.IsNullOrEmpty(originId))
            {
                throw new InvalidOperationException(
                    "Backup capture produced a per-origin high-water entry keyed by an empty origin id. "
                    + "Collectors must normalize an unstamped OriginClusterId to null (see "
                    + "RawEntryCollector.RecordEntry and IncrementalDeltaCollector.OnEntry); "
                    + "an empty key means that normalization was bypassed.");
            }

            provenance.Add(new BackupOriginProvenance(originId, perOriginHighWater[originId]));
        }

        return provenance;
    }

    /// <summary>
    /// Captures the structural topology snapshot: the physical shard count, the
    /// virtual shard space, and the per-shard structural digests at the cut. A
    /// shard whose projection digest is disabled contributes a stable placeholder
    /// digest so the manifest stays self-describing.
    /// <para>
    /// Both figures and the digested shards come from the tree's routing map, not
    /// from a count of shards. Physical shard indices are not contiguous once shard
    /// healing folds a shard away, so addressing shards <c>0..count-1</c> named a
    /// shard the map no longer holds and failed the whole capture; and a tree whose
    /// map was created over a declared slot count does not have the default 4096
    /// virtual slots.
    /// </para>
    /// </summary>
    internal static async Task<BackupTopologySnapshot> BuildTopologyAsync(
        ILattice lattice,
        string? startInclusive,
        string? endExclusive,
        CancellationToken cancellationToken,
        ILogger? logger = null,
        IReadOnlyList<TimeSpan>? retryBackoff = null)
    {
        // Force a refresh: the tree grain is a stateless worker that caches its
        // routing per activation, and a fold or split that landed after that cache
        // was filled would otherwise name a shard the digest read then rejects.
        var routing = await lattice.GetRoutingAsync(forceRefresh: true, cancellationToken).ConfigureAwait(false);
        var physicalShards = routing.Map.GetPhysicalShardIndices();

        // The per-shard digest reads are independent observations of distinct
        // shard roots, so they overlap in one bounded wave instead of paying one
        // serial round trip per shard. Each still goes through the tree's public
        // digest forwarder, because the topology runs under the caller's origin
        // and that forwarder's uniform range-read gate must still apply. Results
        // are returned in shard order and the wave settles every read before a
        // fault is surfaced.
        var digests = await BoundedFanOut.RunAsync(
            physicalShards.Count,
            BoundedFanOut.DefaultWidth,
            i => ResolveShardDigestAsync(
                lattice, physicalShards[i], startInclusive, endExclusive,
                retryBackoff ?? BackupCaptureTransientRetry.DefaultBackoff, logger, cancellationToken),
            cancellationToken).ConfigureAwait(false);

        return new BackupTopologySnapshot(physicalShards.Count, routing.Map.VirtualShardCount, digests);
    }

    private static async Task<string> ResolveShardDigestAsync(
        ILattice lattice,
        int shardIndex,
        string? startInclusive,
        string? endExclusive,
        IReadOnlyList<TimeSpan> retryBackoff,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        try
        {
            // An idempotent read of the shard's maintained digest: a transient
            // timeout is retried rather than ending the capture (#6359).
            var digest = await BackupCaptureTransientRetry.RunAsync(
                () => lattice.GetLeafProjectionDigestForRangeAsync(shardIndex, startInclusive, endExclusive, cancellationToken),
                retryBackoff,
                logger,
                nameof(ILattice.GetLeafProjectionDigestForRangeAsync),
                cancellationToken).ConfigureAwait(false);
            return Convert.ToHexStringLower(digest.Hash);
        }
        catch (InvalidOperationException ex) when (ex is not ILatticeDomainFault)
        {
            // MaintainProjectionDigest is disabled for this tree; the structural
            // digest cannot be re-derived on restore for this shard, so record a
            // stable placeholder rather than failing the capture.
            return $"nodigest-{shardIndex}";
        }
    }

    /// <summary>
    /// Aggregates the per-shard digests into a single structural digest: the
    /// lowercase hexadecimal SHA-256 of the ordered, newline-terminated per-shard
    /// digests. Never empty (a tree always has at least one shard).
    /// </summary>
    private static string ComputeStructuralDigest(IReadOnlyList<string> shardRootDigests) =>
        BackupContentHash.ComputeNewlineTerminatedUtf8(shardRootDigests);
}
