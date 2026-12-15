using System.Buffers;
using System.Buffers.Binary;
using System.IO.Hashing;
using System.Text;
using Microsoft.Extensions.Logging;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Operations;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.Views;

/// <summary>
/// Shadow-swap rebuild, view anti-entropy (<see cref="ReconcileAsync"/>), and the
/// order-independent drift digest (Phase 5) of the view maintainer.
/// <para>
/// <b>Generation-addressed view tree.</b> The live view tree id is resolved
/// through the durable <see cref="ViewCheckpointState.ActiveGeneration"/>:
/// generation <c>0</c> is the legacy <c>view-{name}</c> id (so an
/// already-materialised view keeps its tree across an upgrade) and every
/// generation greater than <c>0</c> is the suffixed <c>view-{name}~g{N}</c>
/// (<c>view-{name}#g{N}</c> for a generation built before the storage-safe
/// separator was adopted; see <see cref="LatticeViewTrees.GenerationSeparator"/>).
/// A rebuild of a locally derived view targets generation
/// <c>ActiveGeneration + 1</c>, builds it fully in the
/// background, then flips the active generation - together with the resume
/// checkpoint - in a single durable <c>WriteStateAsync</c>:
/// the atomic swap. Readers resolve the active generation, so they move from the
/// old fully-built tree to the new fully-built tree with no empty window. A
/// <see cref="LatticeViewReplicationMode.ShipView"/> view instead stays on
/// generation <c>0</c> and is rebuilt in place (see <c>InPlaceRebuildAsync</c>),
/// which does expose a partly built tree while it runs.
/// </para>
/// <para>
/// <b>Crash safety.</b> A crash before the swap leaves
/// <see cref="ViewCheckpointState.ActiveGeneration"/> unchanged, so the prior
/// generation keeps serving; the orphaned shadow under the
/// <c>ActiveGeneration + 1</c> tree id is exactly the next rebuild attempt's
/// target and is cleared before that attempt re-builds. If no rebuild follows,
/// decommission deletes that shadow generation too and advances the checkpoint
/// past it, so a view re-created under the same name never adopts it. The
/// swap is a single write, so it either fully happens or not at all.
/// </para>
/// <para>
/// <b>Deferred reclaim.</b> The swapped-out generation tree is not deleted inline
/// with the swap; instead the swap records it for reclamation after a grace
/// (<see cref="LatticeViewOptions.OldGenerationReclaimGrace"/>) that exceeds the
/// read handle's active-tree cache lifetime, so a reader still holding the prior
/// generation during the brief post-swap staleness window reads a fully-built
/// (if slightly stale) tree rather than a deleted one. Once the grace has elapsed
/// the generation is deleted through the ordinary tree-deletion path, paced and
/// on the regular drain cadence, together with any generation an earlier release
/// left behind (see <c>ViewMaintainerGrain.GenerationReclaim.cs</c>).
/// </para>
/// </summary>
internal sealed partial class ViewMaintainerGrain
{
    /// <summary>The physical source, resume floor and highest HLC of one shadow build.</summary>
    private readonly record struct ShadowBuildResult(string WalTreeId, Dictionary<int, long> Offsets, HybridLogicalClock Highest);

    /// <inheritdoc />
    public async Task RebuildTrackedAsync(LatticeOperationTicket ticket, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ticket);
        using var relay = LatticeOperationRelay.Open(grainFactory, ticket, cancellationToken);
        try
        {
            await RebuildAsync(relay.Token);
            await relay.FlushAsync();
        }
        catch
        {
            await BankRelayedProgressAsync(relay);
            throw;
        }
    }

    /// <inheritdoc />
    public async Task<bool> ReconcileTrackedAsync(LatticeOperationTicket ticket, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(ticket);
        using var relay = LatticeOperationRelay.Open(grainFactory, ticket, cancellationToken);
        try
        {
            var repaired = await ReconcileAsync(relay.Token);
            await relay.FlushAsync();
            return repaired;
        }
        catch
        {
            await BankRelayedProgressAsync(relay);
            throw;
        }
    }

    /// <summary>
    /// Banks a tracked call's coalesced progress on its fault and cancellation
    /// path, so the keys projected before the fault stay recorded (#2545).
    /// </summary>
    private static Task BankRelayedProgressAsync(LatticeOperationRelay relay) => relay.BankProgressAsync();

    /// <summary>
    /// Reports progress to the coordinated operation running this call, if any; a
    /// single null check otherwise. Throws <see cref="OperationCanceledException"/>
    /// once that operation's cancellation has been requested.
    /// </summary>
    private static ValueTask ReportMaintenanceProgressAsync(
        string phase, long completedUnits = 0, long? totalUnits = null, string? unitName = null)
    {
        var progress = LatticeOperationProgress.Current;
        return progress is null
            ? ValueTask.CompletedTask
            : progress.ReportAsync(phase, completedUnits, totalUnits, unitName);
    }

    /// <summary>
    /// Resolves a generation number to its view tree id. Generation <c>0</c> maps
    /// to the legacy <c>view-{name}</c> id for backward compatibility; higher
    /// generations are suffixed. Composed through <see cref="LatticeViewTrees"/>,
    /// which owns the separator.
    /// </summary>
    /// <remarks>
    /// A generation at or below
    /// <see cref="ViewCheckpointState.LegacyGenerationCeiling"/> was built before
    /// the storage-safe separator was adopted, so it is still addressed through
    /// the legacy one - otherwise the change would orphan the live tree of every
    /// view already past generation 0.
    /// </remarks>
    private string GenerationTreeId(long generation) =>
        LatticeViewTrees.ComposeTreeId(
            ViewName,
            generation,
            useLegacySeparator: generation <= (state.State.LegacyGenerationCeiling ?? 0L));

    /// <summary>
    /// Pins <see cref="ViewCheckpointState.LegacyGenerationCeiling"/> on the first
    /// activation after the storage-safe generation separator was adopted, so the
    /// generations this view already built keep resolving to their existing trees
    /// and the next rebuild moves it onto the new naming.
    /// </summary>
    /// <remarks>
    /// Runs before anything resolves a generation tree id, so a rebuild can never
    /// allocate a generation under an unpinned ceiling. Idempotent, and safe to
    /// interrupt: the value is derived from the active generation, so a lost write
    /// is recomputed identically on the next activation.
    /// </remarks>
    private async Task EnsureGenerationNamingPinnedAsync()
    {
        if (state.State.LegacyGenerationCeiling is not null)
        {
            return;
        }

        state.State.LegacyGenerationCeiling = state.State.ActiveGeneration;
        await state.WriteStateAsync();

        if (state.State.ActiveGeneration > 0)
        {
            logger.LogInformation(
                "View '{ViewName}' is at generation {Generation}, which predates the storage-safe generation separator; "
                + "it keeps addressing that generation through the legacy separator and moves to the new one on its next rebuild.",
                ViewName,
                state.State.ActiveGeneration);
        }
    }

    private TimeSpan ReclaimGrace
    {
        get
        {
            var grace = Options.OldGenerationReclaimGrace;
            return grace > TimeSpan.Zero ? grace : LatticeViewOptions.DefaultOldGenerationReclaimGrace;
        }
    }

    /// <summary>
    /// Computes the absolute tick at which the swapped-out generation becomes
    /// eligible for reclamation, saturating at <c>DateTime.MaxValue.Ticks</c> so an
    /// extreme <see cref="LatticeViewOptions.OldGenerationReclaimGrace"/> cannot
    /// overflow the tick sum and wrap to a past instant - which would make the
    /// swapped-out generation eligible immediately and reclaim a tree that may
    /// still be serving live readers.
    /// </summary>
    internal static long SaturatingReclaimEligibleAtTicks(long nowTicks, TimeSpan grace)
    {
        var graceTicks = grace.Ticks;
        return graceTicks > DateTime.MaxValue.Ticks - nowTicks
            ? DateTime.MaxValue.Ticks
            : nowTicks + graceTicks;
    }

    /// <inheritdoc />
    public Task<string> GetActiveTreeIdAsync(CancellationToken cancellationToken = default)
    {
        ViewReplicationTopology.ThrowIfNonStableShipViewGeneration(
            ViewName,
            Options,
            state.State.ActiveGeneration);
        return Task.FromResult(ViewTreeId);
    }

    /// <inheritdoc />
    public async Task<ViewMaintainerStatus> GetStatusAsync(CancellationToken cancellationToken = default)
    {
        var lag = await GetLagAsync(cancellationToken);
        var activeTreeId = await GetActiveTreeIdAsync(cancellationToken);
        return new ViewMaintainerStatus(lag, activeTreeId, ObserveLagAge(lag));
    }

    /// <inheritdoc />
    public async Task<ViewDigest> ComputeViewDigestAsync(CancellationToken cancellationToken = default)
    {
        using var viewReadScope = ViewReadContext.BeginScope();
        ViewReplicationTopology.ThrowIfNonStableShipViewGeneration(
            ViewName,
            Options,
            state.State.ActiveGeneration);
        var registration = catalog.TryGet(ViewName);
        var isAggregation = registration?.IsAggregation ?? false;
        var activeTree = grainFactory.GetGrain<ILattice>(ViewTreeId);
        return await ComputeTreeDigestAsync(activeTree, isAggregation, cancellationToken);
    }

    /// <inheritdoc />
    public async Task<bool> ReconcileAsync(CancellationToken cancellationToken = default)
    {
        await GuardJointMaintenanceAdmissionAsync(cancellationToken);

        // An imminent decommission cancels the reconcile's shadow build (#5729),
        // and a repairing reconcile supersedes any sliced source-swap heal.
        using var maintenanceLink = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, MaintenanceToken);
        cancellationToken = maintenanceLink.Token;
        _healEpoch++;
        _shadowHeal = null;

        using var viewWriteScope = ViewWriteContext.BeginScope();
        await ReleaseUncommittedJointOwnershipAsync();
        if (HasJointOwnership)
        {
            throw new InvalidOperationException($"View '{ViewName}' cannot reconcile before its submitted joint repair checkpoint retires.");
        }

        var registration = catalog.TryGet(ViewName);
        if (registration is null)
        {
            return false;
        }

        var options = Options;
        ViewReplicationTopology.ThrowIfNonStableShipViewGeneration(
            ViewName,
            options,
            state.State.ActiveGeneration);
        var maintenanceRole = ViewReplicationTopology.Resolve(
            ViewName,
            registration.SourceTreeId,
            options,
            replicationContext,
            options.ReplicationMode == LatticeViewReplicationMode.ShipView
                ? GenerationTreeId(0)
                : GenerationTreeId(state.State.ActiveGeneration + 1));

        // ShipView source-digest repair is producer-only. Drift on a consumer's
        // replicated view tree is repaired by replication anti-entropy.
        if (maintenanceRole == ViewReplicationTopology.MaintenanceRole.Suppress
            || (maintenanceRole == ViewReplicationTopology.MaintenanceRole.InferFromSource
                && !await IsSourceLocallyReadableAsync(registration, cancellationToken)))
        {
            await SuppressShipViewConsumerAsync(registration, cancellationToken);
            return false;
        }

        await TryReclaimSupersededGenerationsAsync(cancellationToken);

        // Digest the live active view before touching anything. The shadow build
        // writes only into the shadow generation, so the active tree (and this
        // digest) stays valid across it.
        await ReportMaintenanceProgressAsync(LatticeMaintenanceProgress.Digesting);
        var activeTree = grainFactory.GetGrain<ILattice>(ViewTreeId);
        var liveDigest = await ComputeTreeDigestAsync(activeTree, registration.IsAggregation, cancellationToken);

        // Build the expected view from current source state into the shadow.
        var built = await BuildShadowAsync(registration, cancellationToken);
        await ReportMaintenanceProgressAsync(LatticeMaintenanceProgress.Comparing);
        var shadowTree = grainFactory.GetGrain<ILattice>(GenerationTreeId(state.State.ActiveGeneration + 1));
        var shadowDigest = await ComputeTreeDigestAsync(shadowTree, registration.IsAggregation, cancellationToken);

        if (shadowDigest.ContentEquals(liveDigest))
        {
            // In sync: discard the shadow, keep serving the active generation, and
            // leave the checkpoint untouched so the live tail resumes where it was.
            await ClearTreeAsync(shadowTree, cancellationToken);
            return false;
        }

        if (options.ReplicationMode == LatticeViewReplicationMode.ShipView)
        {
            // The shadow is only a comparison workspace. Repair the stable,
            // replicated generation-0 tree in place so consumers keep following it.
            await ClearTreeAsync(shadowTree, cancellationToken);
            await InPlaceRebuildAsync(registration, cancellationToken);
            return true;
        }

        // DeriveLocally drift: the freshly-built shadow is the repaired view.
        await ReportMaintenanceProgressAsync(LatticeMaintenanceProgress.Swapping);
        await SwapToShadowAsync(registration, built, cancellationToken);
        return true;
    }

    /// <summary>
    /// In-place rebuild for a <see cref="LatticeViewReplicationMode.ShipView"/> view
    /// (Decision B): reprojects current committed source state directly into the
    /// stable generation-0 <c>view-{name}</c> tree, keeping the active generation at
    /// <c>0</c> so the replicated tree id never cycles and matches the operator's
    /// replicated-trees entry. Unlike the shadow-swap rebuild it clears and
    /// re-derives the live tree in place (a brief transient divergence on the
    /// producer that heals on consumers via replication anti-entropy), then advances
    /// the durable checkpoint and re-pins the source WAL cursor at the rebuilt head
    /// in a single state write.
    /// </summary>
    private async Task InPlaceRebuildAsync(ViewRegistration registration, CancellationToken cancellationToken)
    {
        // Terminally degrade any cross-tree slice a staging backstop discarded
        // before the live tree is cleared and re-derived, so a later joint flip
        // can never land that stale slice over the rebuilt view.
        await DegradeBackstopDiscardedCrossTreeAsync();

        var sourceTreeId = registration.SourceTreeId;
        var walTreeId = await ResolveSourcePhysicalAsync(sourceTreeId);
        var partitions = await optionsResolver.GetWalPartitionsAsync(walTreeId);

        // Capture the source head per partition BEFORE clearing/scanning so any
        // source mutation committed during the build is picked up by the resumed
        // tail. Hold each partition's resume floor back below the lowest
        // still-staged offset (computed while staging is still populated) so an
        // in-flight (committed-but-not-yet-flushed) atomic batch whose prepares sit
        // below head is re-read and re-staged by the resumed tail rather than
        // skipped past - otherwise its committed batch would be permanently lost
        // until a later reconcile.
        var capturedOffsets = await CaptureResumeFloorsAsync(walTreeId, partitions, cancellationToken);

        // The capture queues every decided cross-tree batch it retires without
        // replay; degrade those too before anything is cleared or published.
        await DegradeBackstopDiscardedCrossTreeAsync();

        // A rebuild reconverges from current committed source state, so abandon any
        // partially-staged atomic batch (its uncommitted prepares are not part of
        // committed source state); an in-flight batch held back above is re-staged
        // by the resumed tail when it commits.
        _staging.Clear();
        _stagedSourceKeyRefCount.Clear();
        _ordinaryHlcOverStagedKey.Clear();
        _droppedSuperseders.Clear();

        // Freshen the aggregation idempotency keys (see BuildShadowAsync) so the
        // re-accumulation mints fresh sagas rather than re-attaching to the retained
        // sagas of the now-cleared rows.
        if (registration.IsAggregation)
        {
            state.State.RebuildGeneration++;
            await state.WriteStateAsync();
        }

        var viewTree = grainFactory.GetGrain<ILattice>(GenerationTreeId(0));
        await ClearTreeAsync(viewTree, cancellationToken);

        var sourceTree = grainFactory.GetGrain<ILattice>(walTreeId);
        var highest = HybridLogicalClock.Zero;
        var aggregationApplier = registration.IsAggregation ? CreateAggregationApplier(viewTree) : null;

        // Point view writes are batched across source keys (see
        // ViewRebuildWriteBuffer); the aggregation applier keeps its own ordered path.
        var writeBuffer = aggregationApplier is null ? new ViewRebuildWriteBuffer(viewTree) : null;
        HistoryRetentionPolicy historyPolicy = default;
        var historyNowTicks = 0L;
        if (registration.Accumulative)
        {
            historyPolicy = await optionsResolver
                .GetHistoryRetentionAsync(sourceTreeId, Options.HistoryHybridFullValueWindow);
            historyNowTicks = DateTime.UtcNow.Ticks;
        }

        // Drain the source key stream up front before the projection loop. The
        // per-key body does heavy async work (a source read plus one or more
        // view-tree writes) between iterations; interleaving that work between
        // KeysAsync MoveNextAsync calls can let the server-side enumerator idle
        // past its expiration and abort the scan mid-flight. Materialising the
        // key set bounds the enumerator's lifetime to the (write-free) drain.
        // The drain itself still uses ScanKeysAsync rather than the raw
        // primitive: bounding the enumerator's lifetime does nothing about
        // stateless-worker mis-routing, which is per-message and so fires in
        // proportion to concurrent load on the source tree rather than to how
        // long this scan is held open.
        var sourceKeys = new List<string>();
        await ReportMaintenanceProgressAsync(LatticeMaintenanceProgress.Scanning, 0, null, LatticeMaintenanceProgress.Keys);
        await foreach (var key in sourceTree.ScanKeysAsync(cancellationToken: cancellationToken))
        {
            sourceKeys.Add(key);
            await ReportMaintenanceProgressAsync(
                LatticeMaintenanceProgress.Scanning, sourceKeys.Count, null, LatticeMaintenanceProgress.Keys);
        }

        // Bounded ordered read-ahead. The source reads are pure, independent of
        // one another, and independent of the view writes this loop issues (the
        // source and view trees are disjoint), so keeping RebuildFanOutWidth of
        // them in flight cannot change what is read - only when. Results arrive
        // strictly in sourceKeys order, so the projection sees exactly the
        // sequence the serial form did.
        var index = 0;
        await ReportMaintenanceProgressAsync(
            LatticeMaintenanceProgress.Projecting, 0, sourceKeys.Count, LatticeMaintenanceProgress.Keys);
        try
        {
            await foreach (var versioned in BoundedFanOut.ReadAheadAsync(
                sourceKeys,
                RebuildFanOutWidth,
                k => ReadStoredSourceValueAsync(sourceTreeId, walTreeId, k, cancellationToken),
                cancellationToken))
            {
                var key = sourceKeys[index++];
                await ReportMaintenanceProgressAsync(
                    LatticeMaintenanceProgress.Projecting, index, sourceKeys.Count, LatticeMaintenanceProgress.Keys);
                if (versioned.Value is null)
                {
                    continue;
                }

                var synthetic = new LatticeMutation
                {
                    TreeId = sourceTreeId,
                    Kind = MutationKind.Set,
                    Key = key,
                    Value = versioned.Value,
                    Timestamp = versioned.Version,
                    ExpiresAtTicks = versioned.ExpiresAtTicks,
                    Category = MutationCategory.User,
                };

                if (aggregationApplier is not null)
                {
                    foreach (var contribution in registration.AggregationProjection!.Project(ProjectionInput(registration, synthetic)))
                    {
                        await aggregationApplier.ApplyAsync(contribution, cancellationToken);
                    }
                }
                else if (registration.Accumulative)
                {
                    foreach (var write in registration.Projection!.Project(ProjectionInput(registration, synthetic)))
                    {
                        await writeBuffer!.AddAsync(ShapeHistoryWrite(write, historyPolicy, historyNowTicks), cancellationToken);
                    }
                }
                else
                {
                    foreach (var write in registration.Projection!.Project(ProjectionInput(registration, synthetic)))
                    {
                        await writeBuffer!.AddAsync(write, cancellationToken);
                    }
                }

                if (versioned.Version > highest)
                {
                    highest = versioned.Version;
                }
            }

            if (writeBuffer is not null)
            {
                await writeBuffer.FlushAsync(cancellationToken);
            }
        }
        catch when (writeBuffer is { Count: > 0 })
        {
            // Land what the serial form had already applied before the fault,
            // without masking the fault itself.
            await writeBuffer.TryFlushAsync(cancellationToken);
            throw;
        }

        // Keep the active generation at 0 (stable tree id) and advance the resume
        // checkpoint to the captured source heads in one durable write.
        var currentPhysical = await ResolveSourcePhysicalAsync(sourceTreeId);
        if (!string.Equals(currentPhysical, walTreeId, StringComparison.Ordinal))
        {
            _sourceIdentityRebindRequests++;
            throw new StaleTreeRoutingException(sourceTreeId, walTreeId, currentPhysical);
        }

        var retiredPhysical = state.State.BoundPhysicalTreeId;
        state.State.ActiveGeneration = 0;
        state.State.BoundPhysicalTreeId = walTreeId;
        state.State.AppliedOffsets = capturedOffsets;
        ApplyRebuildReplayFence();
        state.State.HighestAppliedTimestamp = highest;
        state.State.ProjectionVersion = registration.ProjectionVersion;
        await state.WriteStateAsync();
        PublishReadPositions(walTreeId, capturedOffsets, retirePrevious: true);

        if (highest > HybridLogicalClock.Zero)
        {
            await cursorRegistry.ReportCursorAsync(walTreeId, ConsumerId, highest, cancellationToken);
            await ReportDrainCheckpointsAsync(walTreeId, highest, cancellationToken);
        }

        if (!string.IsNullOrEmpty(retiredPhysical)
            && !string.Equals(retiredPhysical, walTreeId, StringComparison.Ordinal))
        {
            await cursorRegistry.UnregisterAsync(retiredPhysical, ConsumerId, cancellationToken);
            await WithdrawReadRegistrationAsync(retiredPhysical);
        }
    }

    /// <summary>
    /// Builds the next generation's view tree from current committed source state:
    /// captures each source partition head as the resume floor before scanning,
    /// clears the (normally empty) shadow tree, then range-scans the source
    /// re-projecting every live entry through the same filter / re-key /
    /// aggregation projection the tail path uses - carrying each entry's
    /// <see cref="LatticeMutation.ExpiresAtTicks"/> through so rebuilt entries keep
    /// their TTL. Does not advance the checkpoint or flip the active generation;
    /// the caller swaps.
    /// </summary>
    /// <remarks>
    /// Runs the three build steps back to back in one turn. The source-swap heal
    /// drives the same steps one bounded slice per drain instead (#5546; see
    /// <c>ViewMaintainerGrain.SourceHeal.cs</c>).
    /// </remarks>
    private async Task<ShadowBuildResult> BuildShadowAsync(ViewRegistration registration, CancellationToken cancellationToken)
    {
        var progress = await BeginShadowBuildAsync(registration, cancellationToken);
        await ClearShadowAsync(progress, cancellationToken);
        await ScanShadowKeysAsync(progress, cancellationToken);
        await ProjectShadowSliceAsync(progress, int.MaxValue, cancellationToken);
        return progress.ToResult();
    }

    /// <summary>
    /// First build step: captures the resume floors, abandons staged atomic
    /// batches, and freshens the aggregation idempotency keys. Returns the progress
    /// the remaining steps advance; <see cref="ClearShadowAsync"/> clears the shadow
    /// generation tree next.
    /// </summary>
    private async Task<ShadowBuildProgress> BeginShadowBuildAsync(
        ViewRegistration registration,
        CancellationToken cancellationToken)
    {
        // As for the in-place rebuild: no shadow built from current source state
        // may be swapped in while a discarded cross-tree slice can still flip.
        await DegradeBackstopDiscardedCrossTreeAsync();

        var sourceTreeId = registration.SourceTreeId;
        var walTreeId = await ResolveSourcePhysicalAsync(sourceTreeId);
        var partitions = await optionsResolver.GetWalPartitionsAsync(walTreeId);

        // Capture the source head per partition BEFORE clearing/scanning so any
        // source mutation committed during the build is picked up by the resumed
        // tail (and re-applied idempotently if it was also seen in the scan). Hold
        // each partition's resume floor back below the lowest still-staged offset
        // (computed while staging is still populated) so an in-flight atomic batch
        // whose prepares sit below head is re-read and re-staged by the resumed
        // tail rather than skipped past - otherwise a committed batch whose
        // terminal had not yet arrived at scan time would be permanently lost until
        // a later reconcile.
        var capturedOffsets = await CaptureResumeFloorsAsync(walTreeId, partitions, cancellationToken);

        // The capture queues every decided cross-tree batch it retires without
        // replay; degrade those too before anything is cleared or published.
        await DegradeBackstopDiscardedCrossTreeAsync();

        // A rebuild reconverges the view from current committed source state, so
        // any partially-staged atomic batch is abandoned: its uncommitted prepares
        // are not part of committed source state and must not leak into the view;
        // a committed batch is re-derived from the source rows (and an in-flight
        // batch held back above is re-staged by the resumed tail when it commits).
        _staging.Clear();
        _stagedSourceKeyRefCount.Clear();
        _ordinaryHlcOverStagedKey.Clear();
        _droppedSuperseders.Clear();

        // Bump and durably persist the rebuild generation BEFORE re-applying so the
        // aggregation flip's idempotency keys are freshened: re-using the prior
        // build's operation ids would re-attach to its retained sagas and apply
        // nothing. A build that crashes and retries persists yet another
        // generation, so it never collides with a partially-applied attempt.
        if (registration.IsAggregation)
        {
            state.State.RebuildGeneration++;
            await state.WriteStateAsync();
        }

        var baseGeneration = state.State.ActiveGeneration;
        var shadowTree = grainFactory.GetGrain<ILattice>(GenerationTreeId(baseGeneration + 1));

        // An accumulative (history) view shapes every rebuilt row under the source
        // tree's live retention policy, exactly as the incremental drain does, so a
        // rebuild (initial backfill, fall-off-log recovery, or an explicit operator
        // rebuild) never stores unshaped value bytes. The policy and the apply clock
        // are read once for the whole build.
        HistoryRetentionPolicy historyPolicy = default;
        var historyNowTicks = 0L;
        if (registration.Accumulative)
        {
            historyPolicy = await optionsResolver
                .GetHistoryRetentionAsync(sourceTreeId, Options.HistoryHybridFullValueWindow);
            historyNowTicks = DateTime.UtcNow.Ticks;
        }

        return new ShadowBuildProgress(
            registration,
            walTreeId,
            capturedOffsets,
            baseGeneration,
            _healEpoch,
            shadowTree,
            registration.IsAggregation ? CreateAggregationApplier(shadowTree) : null,
            historyPolicy,
            historyNowTicks);
    }

    /// <summary>
    /// Clears the shadow generation tree of <paramref name="progress"/> and records
    /// that it is clear. The shadow is empty in the steady state, but an earlier
    /// crashed (or abandoned sliced) build may have left a partial generation under
    /// the same id. Kept separate from <see cref="BeginShadowBuildAsync"/> so a
    /// sliced heal that retains its progress resumes a failed clear without
    /// re-capturing the resume floors (#6580); the clear is idempotent.
    /// </summary>
    private async Task ClearShadowAsync(ShadowBuildProgress progress, CancellationToken cancellationToken)
    {
        await ClearTreeAsync(progress.ShadowTree, cancellationToken);
        progress.ShadowCleared = true;
    }

    /// <summary>Second build step: drains the physical source's key set into <paramref name="progress"/>.</summary>
    private async Task ScanShadowKeysAsync(ShadowBuildProgress progress, CancellationToken cancellationToken)
    {
        // Drain the source key stream up front before the projection loop (see the
        // note in InPlaceRebuildAsync): the per-key aggregation / projection writes
        // are heavy enough that interleaving them between KeysAsync MoveNextAsync
        // calls can expire the server-side enumerator and abort the scan. Buffering
        // the key set keeps the enumerator's lifetime to the write-free drain.
        // As there, the drain uses ScanKeysAsync: a short-lived enumerator is
        // still fully exposed to per-message stateless-worker mis-routing.
        var sourceTree = grainFactory.GetGrain<ILattice>(progress.WalTreeId);
        var sourceKeys = new List<string>();
        await ReportMaintenanceProgressAsync(LatticeMaintenanceProgress.Scanning, 0, null, LatticeMaintenanceProgress.Keys);
        await foreach (var key in sourceTree.ScanKeysAsync(cancellationToken: cancellationToken))
        {
            sourceKeys.Add(key);
            await ReportMaintenanceProgressAsync(
                LatticeMaintenanceProgress.Scanning, sourceKeys.Count, null, LatticeMaintenanceProgress.Keys);
        }

        progress.Keys = sourceKeys.ToArray();
        progress.NextIndex = 0;
    }

    /// <summary>
    /// Third build step: re-projects up to <paramref name="maxKeys"/> of the
    /// scanned source keys into the shadow tree, resuming at
    /// <see cref="ShadowBuildProgress.NextIndex"/>. Returns <see langword="true"/>
    /// once every scanned key has been projected.
    /// </summary>
    private async Task<bool> ProjectShadowSliceAsync(
        ShadowBuildProgress progress,
        int maxKeys,
        CancellationToken cancellationToken)
    {
        var keys = progress.Keys!;
        var start = progress.NextIndex;
        var count = (int)Math.Min(maxKeys, (long)keys.Length - start);
        var registration = progress.Registration;
        var sourceTreeId = registration.SourceTreeId;
        var walTreeId = progress.WalTreeId;

        // Bounded ordered read-ahead, exactly as in InPlaceRebuildAsync: source
        // reads are pure and disjoint from the shadow-tree writes, so overlapping
        // RebuildFanOutWidth of them changes only when each key is read, never
        // which value the projection sees or in what order it sees it.
        var index = start;
        var writeBuffer = progress.AggregationApplier is null ? new ViewRebuildWriteBuffer(progress.ShadowTree) : null;
        var projected = start;
        await ReportMaintenanceProgressAsync(
            LatticeMaintenanceProgress.Projecting, index, keys.Length, LatticeMaintenanceProgress.Keys);
        try
        {
            await foreach (var versioned in BoundedFanOut.ReadAheadAsync(
                new ArraySegment<string>(keys, start, count),
                RebuildFanOutWidth,
                k => ReadStoredSourceValueAsync(sourceTreeId, walTreeId, k, cancellationToken),
                cancellationToken))
            {
                var key = keys[index++];
                await ReportMaintenanceProgressAsync(
                    LatticeMaintenanceProgress.Projecting, index, keys.Length, LatticeMaintenanceProgress.Keys);
                if (versioned.Value is not null)
                {
                    await ProjectShadowEntryAsync(progress, writeBuffer, key, versioned, cancellationToken);
                }

                projected = index;

                // Advance only past a fully-applied key: while writes are still
                // buffered, the keys they came from are not applied yet.
                if (writeBuffer is null || writeBuffer.Count == 0)
                {
                    progress.NextIndex = projected;
                }
            }

            if (writeBuffer is not null)
            {
                await writeBuffer.FlushAsync(cancellationToken);
                progress.NextIndex = projected;
            }
        }
        catch when (writeBuffer is { Count: > 0 })
        {
            // A key failed to read or project. The serial form had already applied
            // every earlier key (and the failing key's leading writes) by now, so
            // land the buffer before surfacing the fault: the resume point - and
            // the partial generation a decommission must clean up - stay as before.
            if (await writeBuffer.TryFlushAsync(cancellationToken))
            {
                progress.NextIndex = projected;
            }

            throw;
        }

        return progress.NextIndex >= keys.Length;
    }

    /// <summary>
    /// Re-projects one live source entry into the shadow tree. Point view writes
    /// go through <paramref name="writeBuffer"/>; the caller flushes it.
    /// </summary>
    private async Task ProjectShadowEntryAsync(
        ShadowBuildProgress progress,
        ViewRebuildWriteBuffer? writeBuffer,
        string key,
        VersionedValue versioned,
        CancellationToken cancellationToken)
    {
        var registration = progress.Registration;

        // Synthesize a Set mutation so the build reuses the exact projection
        // logic the tail path uses, carrying the entry's absolute expiry so a
        // rebuilt entry expires in lockstep with its source (TTL preserved).
        var synthetic = new LatticeMutation
        {
            TreeId = registration.SourceTreeId,
            Kind = MutationKind.Set,
            Key = key,
            Value = versioned.Value,
            Timestamp = versioned.Version,
            ExpiresAtTicks = versioned.ExpiresAtTicks,
            Category = MutationCategory.User,
        };

        if (progress.AggregationApplier is { } aggregationApplier)
        {
            foreach (var contribution in registration.AggregationProjection!.Project(ProjectionInput(registration, synthetic)))
            {
                await aggregationApplier.ApplyAsync(contribution, cancellationToken);
            }
        }
        else if (registration.Accumulative)
        {
            foreach (var write in registration.Projection!.Project(ProjectionInput(registration, synthetic)))
            {
                await writeBuffer!.AddAsync(
                    ShapeHistoryWrite(write, progress.HistoryPolicy, progress.HistoryNowTicks),
                    cancellationToken);
            }
        }
        else
        {
            foreach (var write in registration.Projection!.Project(ProjectionInput(registration, synthetic)))
            {
                await writeBuffer!.AddAsync(write, cancellationToken);
            }
        }

        if (versioned.Version > progress.Highest)
        {
            progress.Highest = versioned.Version;
        }
    }

    /// <summary>
    /// The atomic swap: flips the active generation to the freshly-built shadow and
    /// advances the resume checkpoint to the captured source heads in one durable
    /// write, and records the swapped-out generation for deferred reclamation.
    /// </summary>
    private async Task SwapToShadowAsync(
        ViewRegistration registration,
        ShadowBuildResult built,
        CancellationToken cancellationToken)
    {
        var oldGeneration = state.State.ActiveGeneration;
        var newGeneration = oldGeneration + 1;

        // An older generation still pending (two rebuilds within one reclaim
        // grace, already beyond the single post-swap staleness window) is not
        // flushed here: once the record below names the newer one, the older
        // generation falls under the reclaim ceiling and the sweep retires it.

        var currentPhysical = await ResolveSourcePhysicalAsync(registration.SourceTreeId);
        if (!string.Equals(currentPhysical, built.WalTreeId, StringComparison.Ordinal))
        {
            _sourceIdentityRebindRequests++;
            logger.LogWarning(
                "View '{ViewName}' rejected a shadow scanned from '{CapturedPhysical}' after its source moved to '{CurrentPhysical}'.",
                ViewName, built.WalTreeId, currentPhysical);
            throw new StaleTreeRoutingException(registration.SourceTreeId, built.WalTreeId, currentPhysical);
        }

        var retiredPhysical = state.State.BoundPhysicalTreeId;
        state.State.ActiveGeneration = newGeneration;
        state.State.BoundPhysicalTreeId = built.WalTreeId;
        state.State.AppliedOffsets = built.Offsets;
        ApplyRebuildReplayFence();
        state.State.HighestAppliedTimestamp = built.Highest;
        state.State.ProjectionVersion = registration.ProjectionVersion;
        state.State.HasPendingReclaim = true;
        state.State.PendingReclaimGeneration = oldGeneration;
        state.State.ReclaimEligibleAtTicks = SaturatingReclaimEligibleAtTicks(DateTime.UtcNow.Ticks, ReclaimGrace);

        // Single durable commit: readers resolving the active generation flip from
        // the old fully-built tree to the new fully-built tree with no empty window.
        await state.WriteStateAsync();
        PublishReadPositions(built.WalTreeId, built.Offsets, retirePrevious: true);

        if (built.Highest > HybridLogicalClock.Zero)
        {
            await cursorRegistry.ReportCursorAsync(built.WalTreeId, ConsumerId, built.Highest, cancellationToken);
            await ReportDrainCheckpointsAsync(built.WalTreeId, built.Highest, cancellationToken);
        }

        if (!string.IsNullOrEmpty(retiredPhysical)
            && !string.Equals(retiredPhysical, built.WalTreeId, StringComparison.Ordinal))
        {
            await cursorRegistry.UnregisterAsync(retiredPhysical, ConsumerId, cancellationToken);
            await WithdrawReadRegistrationAsync(retiredPhysical);
        }
    }

    /// <summary>
    /// Maximum number of grain calls the rebuild paths keep in flight at once.
    /// </summary>
    /// <remarks>
    /// Adopted unchanged from <see cref="BoundedFanOut.DefaultWidth"/>, a
    /// per-caller burst bound kept below the <see cref="ILattice"/> router
    /// grain's local worker pool; see that type for why the window is bounded
    /// at all.
    /// </remarks>
    internal const int RebuildFanOutWidth = BoundedFanOut.DefaultWidth;

    /// <summary>Deletes every key in <paramref name="tree"/> (including reserved aggregation rows).</summary>
    /// <remarks>
    /// The keys are drained first and then removed with a single
    /// <see cref="ILattice.DeleteRangeAsync"/> spanning them, so clearing an
    /// N-key generation costs one range delete (one call per shard) instead of
    /// N point deletes. The scan is still needed to find the span and to skip
    /// the call on an empty tree.
    /// </remarks>
    private static async Task ClearTreeAsync(ILattice tree, CancellationToken cancellationToken)
    {
        var keys = new List<string>();

        // ScanKeysAsync: an aborted drain here would leave the generation
        // partially cleared, and the abort it recovers from is load-proportional
        // rather than a rare failover event.
        await foreach (var key in tree.ScanKeysAsync(cancellationToken: cancellationToken))
        {
            keys.Add(key);
        }

        if (keys.Count == 0)
        {
            return;
        }

        if (keys.Count == 1)
        {
            await tree.DeleteAsync(keys[0], cancellationToken);
            return;
        }

        // One range delete fans out once per shard instead of one delete per key.
        // [min, max + "\0") spans every scanned key ("\0" appended is the ordinal
        // successor of max). This grain is the tree's only writer, so no other
        // key can land inside the span while it is being cleared.
        var min = keys[0];
        var max = keys[0];
        foreach (var key in keys)
        {
            if (string.CompareOrdinal(key, min) < 0)
            {
                min = key;
            }
            else if (string.CompareOrdinal(key, max) > 0)
            {
                max = key;
            }
        }

        await tree.DeleteRangeAsync(min, max + "\0", cancellationToken);
    }

    /// <summary>
    /// Computes the order-independent <see cref="ViewDigest"/> over a tree's
    /// materialised (key, value) entries. For an aggregation view the scan starts
    /// above the reserved internal-row range so only the materialised group values
    /// are folded. Each entry contributes <c>XxHash128(keyLen || key || value)</c>;
    /// the contributions are XOR-folded (commutative, self-inverse) and the final
    /// hash is <c>XxHash128(xor || entryCount)</c>.
    /// </summary>
    private static Task<ViewDigest> ComputeTreeDigestAsync(ILattice tree, bool isAggregation, CancellationToken cancellationToken) =>
        ComputeTreeDigestAsync(tree, isAggregation, DigestSystemDelay, cancellationToken);

    /// <summary>
    /// Nominal backoff before each reopen of the digest scan after a transient
    /// timeout, before jitter. Its length is the consecutive-reopen budget; the
    /// budget is replenished whenever the reopened scan yields an entry.
    /// </summary>
    internal static readonly TimeSpan[] DigestReopenBackoff =
    [
        TimeSpan.FromSeconds(2),
        TimeSpan.FromSeconds(4),
        TimeSpan.FromSeconds(8),
    ];

    /// <summary>Proportional jitter on <see cref="DigestReopenBackoff"/> (0.25 = +/-25%).</summary>
    private const double DigestBackoffJitter = 0.25;

    /// <summary>The production backoff delay of the digest scan.</summary>
    internal static readonly Func<TimeSpan, CancellationToken, Task> DigestSystemDelay = Task.Delay;

    /// <summary>
    /// Computes the digest as <see cref="ComputeTreeDigestAsync(ILattice, bool, CancellationToken)"/>
    /// does, with an injectable backoff delay.
    /// <para>
    /// The resilient scan beneath reopens only after an aborted enumeration or a
    /// stalled page. A plain transient <see cref="TimeoutException"/> - an Orleans
    /// response timeout on one shard-root page fetch under estate load - used to
    /// propagate and end the whole reconcile <c>Failed</c> in <c>Digesting</c> or
    /// <c>Comparing</c> (issue #6496). The scan now reopens just past the last key it
    /// folded, after a bounded backoff, so no entry is folded twice or skipped. A
    /// timeout that is (or wraps) an <see cref="ILatticeDomainFault"/> - a stalled
    /// page, an exhausted shard-activation budget, an unknown transaction outcome -
    /// is a decision made below and still propagates, as does cancellation. No
    /// timeout, wait, or ceiling is widened.
    /// </para>
    /// </summary>
    internal static async Task<ViewDigest> ComputeTreeDigestAsync(
        ILattice tree,
        bool isAggregation,
        Func<TimeSpan, CancellationToken, Task> delay,
        CancellationToken cancellationToken)
    {
        var floor = isAggregation ? AggregationRowCodec.FirstNonReservedKey : null;
        var accumulator = new byte[16];
        long count = 0;

        var hasher = new XxHash128();
        var entryHash = new byte[16];
        var lengthPrefix = new byte[4];

        // Reuse a single pooled UTF-8 buffer across every scanned entry instead
        // of allocating a fresh byte[] per key. The digest folds one entry per
        // materialised view row, so the previous per-entry Encoding.UTF8.GetBytes
        // allocated once per row; a single reused rental drops that to O(1) for
        // the whole scan. (A stackalloc span cannot be hoisted across the
        // await-foreach in an async method, so the buffer is a rented array.)
        // The appended bytes - length prefix, key bytes, value - are identical,
        // so the computed digest is byte-for-byte unchanged.
        var keyBuffer = ArrayPool<byte>.Shared.Rent(256);
        string? lastKey = null;
        var reopens = 0;
        try
        {
            while (true)
            {
                var start = lastKey is null ? floor : lastKey + "\0";
                var enumerator = tree.ScanEntriesAsync(start, cancellationToken: cancellationToken)
                    .GetAsyncEnumerator(cancellationToken);
                var completed = false;
                try
                {
                    while (true)
                    {
                        bool hasNext;
                        try
                        {
                            hasNext = await enumerator.MoveNextAsync();
                        }
                        catch (Exception ex) when (reopens < DigestReopenBackoff.Length
                            && !cancellationToken.IsCancellationRequested
                            && IsTransientDigestTimeout(ex))
                        {
                            break;
                        }

                        if (!hasNext)
                        {
                            completed = true;
                            break;
                        }

                        reopens = 0;
                        var entry = enumerator.Current;
                        var key = entry.Key;
                        lastKey = key;
                        var maxByteCount = Encoding.UTF8.GetMaxByteCount(key.Length);
                        if (maxByteCount > keyBuffer.Length)
                        {
                            ArrayPool<byte>.Shared.Return(keyBuffer);
                            keyBuffer = ArrayPool<byte>.Shared.Rent(maxByteCount);
                        }

                        var written = Encoding.UTF8.GetBytes(key, keyBuffer);
                        BinaryPrimitives.WriteInt32LittleEndian(lengthPrefix, written);
                        hasher.Append(lengthPrefix);
                        hasher.Append(keyBuffer.AsSpan(0, written));
                        hasher.Append(entry.Value);
                        hasher.GetHashAndReset(entryHash);

                        for (var i = 0; i < 16; i++)
                        {
                            accumulator[i] ^= entryHash[i];
                        }

                        count++;
                    }
                }
                finally
                {
                    await enumerator.DisposeAsync();
                }

                if (completed)
                {
                    break;
                }

                var factor = 1.0 + ((Random.Shared.NextDouble() * 2.0 - 1.0) * DigestBackoffJitter);
                await delay(DigestReopenBackoff[reopens] * factor, cancellationToken);
                reopens++;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(keyBuffer);
        }

        var countBytes = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(countBytes, count);
        hasher.Append(accumulator);
        hasher.Append(countBytes);
        var finalHash = new byte[16];
        hasher.GetHashAndReset(finalHash);

        return new ViewDigest { Hash = finalHash, EntryCount = count };
    }

    /// <summary>
    /// <c>true</c> when <paramref name="ex"/> is a plain transient
    /// <see cref="TimeoutException"/> (an Orleans response timeout) that the digest
    /// scan may reopen past. Any <see cref="ILatticeDomainFault"/> anywhere in the
    /// chain - notably <see cref="ScanPageStalledException"/> and
    /// <see cref="ShardActivationTimeoutException"/>, both <see cref="TimeoutException"/>
    /// subclasses - is a decision taken below and is never retried here.
    /// </summary>
    internal static bool IsTransientDigestTimeout(Exception ex)
    {
        if (ex is not TimeoutException)
        {
            return false;
        }

        for (var e = ex; e is not null; e = e.InnerException)
        {
            if (e is ILatticeDomainFault)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Captures the per-partition resume floor both rebuild paths pin before they
    /// clear staging: each partition's WAL head, held back below the lowest
    /// still-staged offset on that partition so an in-flight atomic batch is
    /// re-read by the resumed tail rather than skipped past.
    /// <para>
    /// The head probes are pure reads of <b>distinct</b> partitions, so none can
    /// observe another's effect and their completion order is immaterial; they now
    /// overlap in bounded waves instead of costing one round-trip latency each.
    /// The staged-floor fold stays <b>after</b> the fan-out and before the caller
    /// clears <c>_staging</c>, so every floor is still computed against the same
    /// fully-populated staging map the serial walk read, and the captured offsets
    /// are identical to the ones it produced.
    /// </para>
    /// </summary>
    private async Task<Dictionary<int, long>> CaptureResumeFloorsAsync(
        string walTreeId,
        int partitions,
        CancellationToken cancellationToken)
    {
        // Register as an offset consumer of this log before probing its heads, and
        // publish the captured floors before the source scan, so a WAL GC pass on
        // any silo holds every entry the resumed tail will need (issue #4584).
        await EnsureReadRegisteredAsync(walTreeId);
        var capturedOffsets = new Dictionary<int, long>(Math.Max(0, partitions));
        if (partitions <= 0)
        {
            _pendingRebuildFence = null;
            _abandonedBatchCommitted = false;
            return capturedOffsets;
        }

        // One partition has nothing to overlap: keep the direct await.
        var heads = partitions == 1
            ? [await commitLogReader.GetHeadOffsetAsync(walTreeId, 0, cancellationToken)]
            : await BoundedFanOut.RunAsync(
                partitions,
                BoundedFanOut.DefaultWidth,
                partition => commitLogReader.GetHeadOffsetAsync(walTreeId, partition, cancellationToken),
                cancellationToken);

        for (var partition = 0; partition < heads.Length; partition++)
        {
            capturedOffsets[partition] = ResumeFloor(heads[partition], partition);
        }

        // Lower the floors below any in-flight batch's unread prepares too, and
        // plan the replay fence the rebuild's checkpoint write persists.
        await PlanRebuildReplayAsync(walTreeId, heads, capturedOffsets, cancellationToken);
        PublishReadPositions(walTreeId, capturedOffsets);
        return capturedOffsets;

        long ResumeFloor(long head, int partition)
        {
            var floor = head - 1;
            var stagedFloor = string.Equals(state.State.BoundPhysicalTreeId, walTreeId, StringComparison.Ordinal)
                ? HeldFloorForPartition(partition)
                : long.MaxValue;
            if (stagedFloor != long.MaxValue && stagedFloor - 1 < floor)
            {
                floor = stagedFloor - 1;
            }

            return floor;
        }
    }
}
