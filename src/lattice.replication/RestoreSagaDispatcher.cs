using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.Backup;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Replication.Grains;

namespace Orleans.Lattice.Replication;

/// <summary>
/// The real <see cref="IRestoreSagaDispatcher"/> for a replication-enabled host.
/// Promotes a restore whose <b>target tree is currently replicated</b> into an
/// all-or-nothing coordinated multi-cluster restore across the target's current
/// peer set, and declines (returns <c>null</c>, so the caller runs the plain
/// local shadow-cutover) otherwise. The decision is a function of the target tree
/// now, never of the backup's origin, which yields the four dispatch cases:
/// <list type="bullet">
///   <item><description>Replicated backup into a replicated target -> saga.</description></item>
///   <item><description>Unreplicated backup into a replicated target -> saga.</description></item>
///   <item><description>Replicated backup into an unreplicated target -> local, no saga.</description></item>
///   <item><description>Unreplicated backup into an unreplicated target -> local, no saga.</description></item>
/// </list>
/// <para>
/// Before starting the saga the dispatcher runs an admission pre-flight: it probes
/// the target's self-describing size against the coordinator cluster's capacity
/// and refuses an infeasible target up front, and it refuses to start unless every
/// current peer of the target is reachable (all-or-nothing; no partial restore).
/// It then starts the <see cref="ICrossClusterSagaCoordinatorGrain"/> over the
/// peer set plus this cluster and follows the saga's status until it completes
/// (never awaiting the whole saga inside one grain call, issue #5506), and on a
/// committed outcome returns the local cluster's restore result.
/// </para>
/// </summary>
internal sealed class RestoreSagaDispatcher(
    IReplicatedTreeMembership membership,
    IReplicationTopology topology,
    ILatticeCoordinatedRestoreEngine? engine,
    IRestoreCapacityProbe capacity,
    ISagaControlChannel controlChannel,
    IGrainFactory grainFactory,
    RestoreParticipant localParticipant,
    IOptionsMonitor<LatticeReplicationOptions> options,
    ILogger<RestoreSagaDispatcher> logger,
    ILatticeBackupSetResolver? setResolver = null) : IRestoreSagaDispatcher
{
    /// <summary>The default interval between reads of a running saga's status.</summary>
    internal static readonly TimeSpan DefaultStatusPollInterval = TimeSpan.FromMilliseconds(250);

    /// <summary>The default minimum interval between drives of a saga that stopped short.</summary>
    internal static readonly TimeSpan DefaultRedriveInterval = TimeSpan.FromSeconds(5);

    /// <summary>The interval between reads of a running saga's status. Tests shorten it.</summary>
    internal TimeSpan StatusPollInterval { get; init; } = DefaultStatusPollInterval;

    /// <summary>The minimum interval between drives of a saga that stopped short. Tests shorten it.</summary>
    internal TimeSpan RedriveInterval { get; init; } = DefaultRedriveInterval;

    /// <inheritdoc />
    public async Task<LatticeRestoreResult?> TryDispatchAsync(
        LatticeRestoreRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        // No coordinated-restore engine wired means the backup package is absent on
        // this host: there is nothing to promote to a saga, so decline and let the
        // caller run its plain local restore. This mirrors the restore participant's
        // optional posture and lets a replication-only host build and start (the
        // dispatcher is registered even when backup is not wired).
        if (engine is null)
        {
            return null;
        }

        // The local membership answers from a per-silo snapshot that can lag an
        // enable committed on another silo (#5462). A stale "not replicated" would
        // replace a replicated tree here while its peers keep the writes the
        // replacement discards, so every decline is confirmed against a refreshed
        // snapshot first (at most one refresh per dispatch). Only "not replicated"
        // is confirmed: a stale "replicated" errs toward the coordinated path,
        // whose participants refuse loudly rather than diverge.
        var refreshed = false;
        async Task<bool> ConfirmedNotReplicatedAsync(Func<bool> notReplicated)
        {
            if (!notReplicated())
            {
                return false;
            }

            if (refreshed || membership is not IRefreshableReplicatedTreeMembership refreshable)
            {
                return true;
            }

            refreshed = true;
            await RefreshMembershipAsync(refreshable, $"restore of backup '{request.BackupId}'", cancellationToken);
            return notReplicated();
        }

        // Fast local paths that avoid any manifest I/O: an explicitly targeted
        // tree that is not replicated, or a host with no replicated trees at all,
        // always takes the plain local restore.
        if (request.TargetTreeId is { } explicitTarget
            && await ConfirmedNotReplicatedAsync(() => !membership.IsReplicated(explicitTarget)))
        {
            return null;
        }

        if (await ConfirmedNotReplicatedAsync(() => membership.ReplicatedTrees.Count == 0))
        {
            return null;
        }

        // Resolve the effective target tree and self-describing size from the
        // manifest chain (needed when the request restores into the captured tree).
        var report = await engine.ProbeAdmissionAsync(request, cancellationToken);
        var targetTree = report.TargetTreeId;

        // The decision is keyed on the target tree's replication status now.
        if (await ConfirmedNotReplicatedAsync(() => !membership.IsReplicated(targetTree)))
        {
            return null;
        }

        // Admission: refuse an infeasible target on the coordinator cluster before
        // fencing the fleet or building any shadow (the same posture as an offline
        // peer). Participant clusters re-check their own headroom in prepare.
        if (!await capacity.CanHostAsync(report, cancellationToken))
        {
            // The caller-facing message names the refusal, never the measurements
            // behind it: the byte length and shard count are the target tree's
            // stored size and topology, which a caller reaching an infeasible
            // admission has no entitlement to read. They are logged instead, where
            // an operator can act on them.
            logger.LogWarning(
                "Coordinated restore of backup '{BackupId}' into replicated tree '{TargetTree}' is infeasible " +
                "on the coordinator cluster: {Bytes} byte(s) over {Shards} shard(s).",
                request.BackupId, targetTree, report.TotalByteLength, report.ShardCount);

            throw new LatticeRestoreValidationException(
                $"Coordinated restore of backup '{request.BackupId}' into replicated tree '{targetTree}' " +
                $"is infeasible on the coordinator cluster.");
        }

        var self = options.CurrentValue.ClusterId;
        var peers = topology.CurrentPeers;
        var sagaId = DeriveSagaId(request.BackupId, targetTree);

        // All-or-nothing: refuse to start unless every current peer is reachable.
        var probe = new SagaControlRequest
        {
            SagaId = sagaId,
            TargetTree = targetTree,
            ManifestId = request.BackupId,
            CoordinatorClusterId = self,
        };
        await EnsurePeersReachableAsync(
            peers, probe, self,
            $"restore of backup '{request.BackupId}' into replicated tree '{targetTree}'",
            cancellationToken);

        // Participant set: the target's current peers plus this (coordinator)
        // cluster, de-duplicated. The coordinator grain canonicalises the set.
        var participants = BuildParticipantSet(self, peers);

        logger.LogInformation(
            "Dispatching coordinated restore of backup '{BackupId}' into replicated tree '{TargetTree}' " +
            "as saga '{SagaId}' over {Count} cluster(s).",
            request.BackupId, targetTree, sagaId, participants.Count);

        var coordinator = grainFactory.GetGrain<ICrossClusterSagaCoordinatorGrain>(sagaId);
        var outcome = await RunSagaAsync(
            coordinator, sagaId, participants, targetTree, request.BackupId, self, setId: null,
            ct => IsCutoverLiveAsync(request.BackupId, targetTree, ct),
            cancellationToken);

        if (outcome != CrossClusterSagaOutcome.Committed)
        {
            throw new LatticeRestoreValidationException(
                $"Coordinated restore of backup '{request.BackupId}' into replicated tree '{targetTree}' " +
                $"aborted: at least one cluster could not prepare. Every cluster was compensated back to " +
                $"its pre-restore state.");
        }

        // Return the local cluster's build/commit result so the public restore
        // surface is unchanged. The participant caches it only on the silo hosting
        // its activation, so when this silo does not hold it (another silo built it,
        // or a reactivation dropped it) the result is resolved from the registry.
        if (localParticipant.TryGetLocalResult(sagaId, out var local) && local is not null)
        {
            return local;
        }

        return await ResolveCommittedResultAsync(
            request.BackupId, targetTree, sagaId, report.ManifestChain, cancellationToken);
    }

    /// <summary>
    /// Resolves the committed shadow-cutover result of a coordinated restore of
    /// <paramref name="targetTree"/> from server-held state, for a silo that does
    /// not hold the participant's in-memory result (#6368). The shadow id is
    /// re-derived deterministically, exactly as the participant derived it, and the
    /// copy the commit replaced is read from the revert target the commit stamped
    /// on that shadow's registry entry. When either cannot be established - the
    /// shadow is not registered as a restore copy of this tree, carries no revert
    /// target, or is already final - the result fails closed: it carries no
    /// physical ids, so it can never be reverted.
    /// </summary>
    private async Task<LatticeRestoreResult> ResolveCommittedResultAsync(
        string backupId,
        string targetTree,
        string sagaId,
        IReadOnlyList<string> manifestChain,
        CancellationToken cancellationToken)
    {
        string? shadowId = null;
        string? previousId = null;
        try
        {
            if (await TryResolveLiveCutoverAsync(backupId, targetTree, cancellationToken) is { } live)
            {
                shadowId = live.ShadowId;
                previousId = live.PreviousId;
            }
            else
            {
                logger.LogWarning(
                    "Coordinated restore saga '{SagaId}' committed tree '{TargetTree}', but its revert target " +
                    "could not be established on this silo; the result is reported as not revertable.",
                    sagaId, targetTree);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex,
                "Coordinated restore saga '{SagaId}' committed tree '{TargetTree}', but resolving its revert " +
                "target failed; the result is reported as not revertable.",
                sagaId, targetTree);
        }

        return new LatticeRestoreResult(
            backupId: backupId,
            targetTreeId: targetTree,
            mode: LatticeRestoreMode.ShadowCutover,
            operationId: sagaId,
            manifestChain: manifestChain,
            entriesApplied: 0,
            shadowPhysicalTreeId: shadowId,
            previousPhysicalTreeId: previousId);
    }

    /// <summary>
    /// Reads the registry entry of the shadow a coordinated restore of
    /// <paramref name="backupId"/> into <paramref name="targetTree"/> builds (the id
    /// is derived exactly as the participant derives it) and returns that shadow and
    /// the copy its commit replaced while the cutover still stands: the shadow is
    /// registered as a restore copy of the target, is not final, and still carries
    /// its revert target. Returns <c>null</c> when the cutover does not stand - it
    /// was reverted (which clears the revert target), finalized, or never happened.
    /// </summary>
    private async Task<(string ShadowId, string PreviousId)?> TryResolveLiveCutoverAsync(
        string backupId, string targetTree, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var candidate = engine!.ResolveShadowTreeId(new LatticeRestoreRequest(
            backupId: backupId,
            targetTreeId: targetTree,
            scope: null,
            mode: LatticeRestoreMode.ShadowCutover));
        TreeRegistryEntry? entry;
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            entry = await grainFactory.GetLatticeRegistry().GetEntryAsync(candidate);
        }

        if (entry is { RestoreFinal: false, RestoreRevertPhysicalTreeId: { Length: > 0 } revertTarget }
            && string.Equals(entry.RestoreShadowOfTreeId, targetTree, StringComparison.Ordinal))
        {
            return (candidate, revertTarget);
        }

        return null;
    }

    private async Task<bool> IsCutoverLiveAsync(string backupId, string targetTree, CancellationToken cancellationToken) =>
        await TryResolveLiveCutoverAsync(backupId, targetTree, cancellationToken) is not null;

    /// <summary>
    /// Retires a finished verdict that no longer describes the tree, so the saga
    /// runs again instead of re-attaching to it (#6383). Saga ids are derived from
    /// the backup and target, so restoring the same backup into the same tree after
    /// a revert lands on the coordinator that recorded the first, now undone,
    /// restore; re-attaching would report that stale commit (and a result with no
    /// revert target) without restoring anything. A committed verdict is retired
    /// only when <paramref name="isCutoverLive"/> confirms its cutover no longer
    /// stands; an aborted verdict was compensated, so a new attempt is always
    /// correct. A saga in flight, a committed one whose cutover still stands, or a
    /// check that fails is left alone, which keeps a retried dispatch idempotent.
    /// </summary>
    private async Task<bool> RetireStaleVerdictAsync(
        ICrossClusterSagaCoordinatorGrain coordinator,
        string sagaId,
        CrossClusterSagaStatus status,
        Func<CancellationToken, Task<bool>> isCutoverLive,
        CancellationToken cancellationToken)
    {
        if (status.Phase != CrossClusterSagaPhase.Completed)
        {
            return false;
        }

        if (status.Outcome == CrossClusterSagaOutcome.Committed)
        {
            bool live;
            try
            {
                live = await isCutoverLive(cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(ex,
                    "Could not establish whether committed restore saga '{SagaId}' still stands; re-attaching.",
                    sagaId);
                return false;
            }

            if (live)
            {
                return false;
            }
        }

        if (!await RetireCompletedAsync(coordinator, sagaId, cancellationToken))
        {
            return false;
        }

        logger.LogInformation(
            "Restore saga '{SagaId}' had completed ({Outcome}) but its effect no longer stands; " +
            "starting a new run.",
            sagaId, status.Outcome);
        return true;
    }

    /// <summary>
    /// Retires the coordinator's completed verdict, resuming rather than failing
    /// when the call misses its response deadline (#6679). The retire is a
    /// non-interleaved coordinator turn that clears persisted state and a
    /// reminder, so under storage or silo load it can still be running when the
    /// caller's response timeout fires; that timeout says nothing about whether
    /// the retire landed. The retire is idempotent and its effect is visible
    /// through the interleaved <see cref="ICrossClusterSagaCoordinatorGrain.GetStatusAsync"/>,
    /// so after a timeout this reads the status: a phase other than
    /// <see cref="CrossClusterSagaPhase.Completed"/> means the retire landed;
    /// otherwise the retire is issued again, queueing behind any one still
    /// running. Only a timeout is resumed - any other fault propagates - and
    /// cancelling stops the wait.
    /// </summary>
    private async Task<bool> RetireCompletedAsync(
        ICrossClusterSagaCoordinatorGrain coordinator,
        string sagaId,
        CancellationToken cancellationToken)
    {
        var timedOut = false;
        while (true)
        {
            try
            {
                if (await coordinator.RetireCompletedAsync())
                {
                    return true;
                }

                // A no-op retire before any timeout means the verdict was never
                // ours to retire; after one, it can mean our earlier attempt landed,
                // which the status read below settles.
                if (!timedOut)
                {
                    return false;
                }
            }
            catch (TimeoutException ex)
            {
                timedOut = true;
                logger.LogWarning(ex,
                    "Retiring the completed verdict of restore saga '{SagaId}' did not answer in time; " +
                    "checking whether it landed before retrying.",
                    sagaId);
            }

            await Task.Delay(StatusPollInterval, cancellationToken);
            if (await TryGetStatusAsync(coordinator, sagaId) is { } current
                && current.Phase != CrossClusterSagaPhase.Completed)
            {
                return true;
            }
        }
    }

    /// <summary>
    /// Starts or re-attaches to the saga, re-issuing the call when it misses its
    /// response deadline (#6679). Begin is idempotent - a repeat re-attaches to the
    /// saga the first call recorded - so a slow answer is retried rather than
    /// failing the restore. Cancelling stops the wait.
    /// </summary>
    private async Task<CrossClusterSagaStatus> BeginAsync(
        ICrossClusterSagaCoordinatorGrain coordinator,
        string sagaId,
        List<string> participants,
        string targetTree,
        string manifestId,
        string self,
        string? setId,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            try
            {
                return await coordinator.BeginAsync(participants, targetTree, manifestId, self, setId);
            }
            catch (TimeoutException ex)
            {
                logger.LogWarning(ex,
                    "Starting restore saga '{SagaId}' did not answer in time; starting it again.",
                    sagaId);
            }

            await Task.Delay(StatusPollInterval, cancellationToken);
        }
    }

    /// <summary>
    /// Reads the coordinator's status, returning <c>null</c> when the read misses
    /// its response deadline (#6679). The read is idempotent, so a caller polling
    /// it simply reads again on its next poll rather than failing the restore on
    /// a slow answer.
    /// </summary>
    private async Task<CrossClusterSagaStatus?> TryGetStatusAsync(
        ICrossClusterSagaCoordinatorGrain coordinator, string sagaId)
    {
        try
        {
            return await coordinator.GetStatusAsync();
        }
        catch (TimeoutException ex)
        {
            logger.LogWarning(ex,
                "Reading the status of restore saga '{SagaId}' did not answer in time; reading it again.",
                sagaId);
            return null;
        }
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<LatticeRestoreResult>?> TryDispatchSetAsync(
        string setId, LatticeRestoreMode mode, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(setId);

        // No engine or no set read seam wired means the backup package is absent or
        // set restore is unsupported here: decline so the caller runs the plain
        // local multi-tree restore.
        if (engine is null || setResolver is null)
        {
            return null;
        }

        // Expand the set into its member trees. An empty result means the id is not
        // a set id (a single-tree backup id), so the caller handles it as such.
        var members = await setResolver.ResolveMembersAsync(setId, cancellationToken);
        if (members.Count == 0)
        {
            return null;
        }

        // Set-level dispatch decision, keyed on the members' replication status now:
        // if NO member tree is replicated the whole set takes the plain local
        // multi-tree restore (no saga); if ANY member tree is replicated the set
        // runs one saga so it stays cross-tree atomic, with local-only members
        // riding along as local participants in the same saga.
        var anyReplicated = AnyMemberReplicated(members);

        // A stale per-silo snapshot must not send a set holding a replicated tree
        // down the uncoordinated local path (#5462): confirm against a refreshed one.
        if (!anyReplicated && membership is IRefreshableReplicatedTreeMembership refreshable)
        {
            await RefreshMembershipAsync(refreshable, $"restore of backup set '{setId}'", cancellationToken);
            anyReplicated = AnyMemberReplicated(members);
        }

        if (!anyReplicated)
        {
            return null;
        }

        var self = options.CurrentValue.ClusterId;
        var peers = topology.CurrentPeers;
        var sagaId = DeriveSetSagaId(setId);

        // All-or-nothing across the union of the replicated members' peer sets. The
        // topology exposes a single flat peer set, so the union is this cluster plus
        // the current peers; every participant restores only the subset of the set's
        // trees it hosts.
        var probe = new SagaControlRequest
        {
            SagaId = sagaId,
            TargetTree = setId,
            ManifestId = setId,
            CoordinatorClusterId = self,
            SetId = setId,
        };
        await EnsurePeersReachableAsync(
            peers, probe, self, $"restore of backup set '{setId}'", cancellationToken);

        var participants = BuildParticipantSet(self, peers);

        logger.LogInformation(
            "Dispatching coordinated restore of backup set '{SetId}' as saga '{SagaId}' over {Count} " +
            "cluster(s) ({MemberCount} member tree(s)).",
            setId, sagaId, participants.Count, members.Count);

        // One saga for the whole set: the set id threads through the coordinator so
        // every outgoing control request carries it and each participant flips the
        // set's hosted member trees as one group.
        var coordinator = grainFactory.GetGrain<ICrossClusterSagaCoordinatorGrain>(sagaId);
        var outcome = await RunSagaAsync(
            coordinator, sagaId, participants, setId, setId, self, setId,
            async ct =>
            {
                foreach (var member in members)
                {
                    if (!await IsCutoverLiveAsync(member.BackupId, member.TreeId, ct))
                    {
                        return false;
                    }
                }

                return true;
            },
            cancellationToken);

        if (outcome != CrossClusterSagaOutcome.Committed)
        {
            throw new LatticeRestoreValidationException(
                $"Coordinated restore of backup set '{setId}' aborted: at least one cluster could not prepare. " +
                $"Every cluster was compensated back to its pre-restore state, so no member tree was left " +
                $"committed while another aborted.");
        }

        // Return the local cluster's per-member build/commit results so the public
        // set-restore surface reports what this cluster restored. When this silo
        // does not hold the participant's in-memory group, resolve each member's
        // result from the registry (#6368).
        if (localParticipant.TryGetLocalSetResult(sagaId, out var localResults) && localResults is not null)
        {
            return localResults;
        }

        var synthesized = new List<LatticeRestoreResult>(members.Count);
        foreach (var member in members)
        {
            synthesized.Add(await ResolveCommittedResultAsync(
                member.BackupId, member.TreeId, sagaId, Array.Empty<string>(), cancellationToken));
        }

        return synthesized;
    }

    /// <summary>Whether any of <paramref name="members"/> is replicated per the current membership.</summary>
    private bool AnyMemberReplicated(IReadOnlyList<BackupSetMember> members)
    {
        foreach (var member in members)
        {
            if (membership.IsReplicated(member.TreeId))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Brings the membership snapshot up to date before a decline, and refuses
    /// the restore when it cannot (#5462): without a current answer this cluster
    /// cannot tell a replicated target from an unreplicated one, and treating it
    /// as unreplicated would replace it uncoordinated while its peers diverge.
    /// </summary>
    private async Task RefreshMembershipAsync(
        IRefreshableReplicatedTreeMembership refreshable, string subject, CancellationToken cancellationToken)
    {
        try
        {
            await refreshable.RefreshAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger.LogWarning(ex,
                "Coordinated restore: could not read the replication configuration to confirm whether the {Subject} "
                + "targets a replicated tree; refusing rather than risk an uncoordinated replacement.",
                subject);
            throw new LatticeRestoreValidationException(
                $"The {subject} was refused: this cluster could not read its replication configuration to establish "
                + "whether the target is replicated, and restoring a replicated tree without coordinating its peers "
                + "would leave them diverged. Retry once the configuration is readable.");
        }
    }

    /// <summary>
    /// Starts the saga on <paramref name="coordinator"/> and follows it to
    /// completion without holding any one grain call open for its length (issue
    /// #5506): the coordinator records the saga, advances it in one-way drives of
    /// its own, and this loop reads its status until it completes. A saga can run
    /// far longer than a grain call's response timeout, and awaiting it inside one
    /// call reported a committed saga as a failed restore.
    /// <para>
    /// A drive that stops short (a transient prepare or finalize fault) leaves
    /// the saga where it was; the loop asks for another drive no more often than
    /// <see cref="RedriveInterval"/>, and the coordinator's keepalive reminder
    /// resumes it too. The coordinator bounds a saga that cannot finish preparing
    /// with its own prepare deadline, recording an abort. A saga a participant
    /// refused cannot complete without operator repair and is reported as such.
    /// Cancelling stops the wait, not the saga.
    /// </para>
    /// </summary>
    private async Task<CrossClusterSagaOutcome> RunSagaAsync(
        ICrossClusterSagaCoordinatorGrain coordinator,
        string sagaId,
        List<string> participants,
        string targetTree,
        string manifestId,
        string self,
        string? setId,
        Func<CancellationToken, Task<bool>> isCutoverLive,
        CancellationToken cancellationToken)
    {
        var status = await BeginAsync(
            coordinator, sagaId, participants, targetTree, manifestId, self, setId, cancellationToken);
        if (await RetireStaleVerdictAsync(coordinator, sagaId, status, isCutoverLive, cancellationToken))
        {
            status = await BeginAsync(
                coordinator, sagaId, participants, targetTree, manifestId, self, setId, cancellationToken);
        }

        var driven = false;
        var lastDrive = 0L;
        while (!status.IsComplete)
        {
            if (status.RequiresRepair)
            {
                throw new InvalidOperationException(status.Detail
                    ?? $"Cross-cluster saga '{sagaId}' was refused by a participant and needs operator repair.");
            }

            if (!status.IsDriving && (!driven || Stopwatch.GetElapsedTime(lastDrive) >= RedriveInterval))
            {
                if (driven)
                {
                    logger.LogWarning(
                        "Coordinated restore saga '{SagaId}' stopped in phase {Phase} ({Detail}); driving it again.",
                        sagaId, status.Phase, status.Detail);
                }

                await coordinator.DriveAsync();
                driven = true;
                lastDrive = Stopwatch.GetTimestamp();
            }

            await Task.Delay(StatusPollInterval, cancellationToken);
            status = await TryGetStatusAsync(coordinator, sagaId) ?? status;
        }

        return status.Outcome ?? CrossClusterSagaOutcome.Committed;
    }

    /// <summary>
    /// Probes each peer over the saga control channel and throws if any is
    /// unreachable, so the coordinator refuses to start a partial restore. The
    /// <paramref name="probe"/> carries the saga identity (and, for a set restore,
    /// the set id); <paramref name="subject"/> names the restore in the refusal
    /// message.
    /// </summary>
    private async Task EnsurePeersReachableAsync(
        IReadOnlyCollection<string> peers,
        SagaControlRequest probe,
        string self,
        string subject,
        CancellationToken cancellationToken)
    {
        var unreachable = new List<string>();
        foreach (var peer in peers)
        {
            if (string.Equals(peer, self, StringComparison.Ordinal))
            {
                continue;
            }

            try
            {
                await controlChannel.GetStatusAsync(peer, probe, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex,
                    "Coordinated restore: peer '{Peer}' is unreachable; refusing to start a partial restore.",
                    peer);
                unreachable.Add(peer);
            }
        }

        if (unreachable.Count > 0)
        {
            throw new LatticeRestoreValidationException(
                $"Coordinated {subject} refused: peer(s) [{string.Join(", ", unreachable)}] are unreachable. " +
                $"A coordinated restore is all-or-nothing across every current peer.");
        }
    }

    /// <summary>
    /// Builds the participant cluster set for a saga: this (coordinator) cluster
    /// plus every current peer, de-duplicated. The coordinator grain canonicalises
    /// the set.
    /// </summary>
    private static List<string> BuildParticipantSet(string self, IReadOnlyCollection<string> peers)
    {
        var participants = new List<string>(peers.Count + 1) { self };
        foreach (var peer in peers)
        {
            if (!string.Equals(peer, self, StringComparison.Ordinal))
            {
                participants.Add(peer);
            }
        }

        return participants;
    }

    /// <summary>
    /// Deterministically derives the saga id from the backup id and target tree so
    /// a retried restore re-attaches to the same saga rather than starting a new
    /// one.
    /// </summary>
    private static string DeriveSagaId(string backupId, string targetTree)
    {
        var canonical = $"{backupId}\u001f{targetTree}";
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(canonical));
        return $"restore-{Convert.ToHexString(hash.AsSpan(0, 16)).ToLowerInvariant()}";
    }

    /// <summary>
    /// Deterministically derives the saga id for a <b>set</b> restore from the set
    /// id, so a retried set restore re-attaches to the same saga. Distinct from the
    /// single-tree derivation so a set id and a single-tree backup id can never
    /// collide on a saga id.
    /// </summary>
    private static string DeriveSetSagaId(string setId)
    {
        var canonical = $"set\u001f{setId}";
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(canonical));
        return $"restore-set-{Convert.ToHexString(hash.AsSpan(0, 16)).ToLowerInvariant()}";
    }
}
