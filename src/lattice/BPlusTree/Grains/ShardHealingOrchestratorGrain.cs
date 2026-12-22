using System.Buffers;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Per-tree steady-state orchestrator for automatic over-split healing: the
/// driver that turns online shard consolidation from a capability an operator
/// must discover and invoke into something that simply happens on an existing
/// deployment.
/// <para>
/// Each sweep observes the tree's shape, decides with the pure
/// <see cref="ShardHealingDecisionCore"/>, drives any fold already in flight
/// forward by one bounded pass, and admits at most one new fold. The
/// scheduling policy - which pairs, in what order, how many at once, and when
/// to stand aside - lives here; the correctness of a single fold lives in
/// <see cref="ITreeShardConsolidationGrain"/>.
/// </para>
/// <para>
/// <b>Cost of a healthy tree.</b> A tree at or below its base shard count is
/// settled from the routing map alone
/// (<see cref="ShardHealingDecisionCore.DecideStructural"/>), so steady-state
/// observation costs one registry read per sweep and polls no shard at all.
/// Only a tree that really is over-split pays for a hotness sweep, and only
/// then in proportion to its own damage.
/// </para>
/// <para>
/// <b>Estate load shedding</b> (epic #6907, item #6915). While a storage target
/// the tree's maintenance touches is shedding, a sweep that would admit a new
/// fold reports <see cref="ShardHealingDecision.EstateLoadShedding"/> instead
/// and admits it once the target recovers or the deferral is overdue. Folds
/// already in flight are still driven.
/// </para>
/// <para>
/// Key format: <c>{treeId}</c>.
/// </para>
/// </summary>
internal sealed class ShardHealingOrchestratorGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    LatticeOptionsResolver optionsResolver,
    ILogger<ShardHealingOrchestratorGrain> logger,
    [PersistentState("shard-healing", LatticeOptions.StorageProviderName)]
    IPersistentState<ShardHealingOrchestratorState> state) : IShardHealingOrchestratorGrain, IRemindable, IGrainBase
{
    private const string KeepaliveReminderName = "shard-healing";

    private string TreeId => context.GrainId.Key.ToString()!;
    private LatticeOptions Options => optionsMonitor.Get(TreeId);
    IGrainContext IGrainBase.GrainContext => context;

    /// <summary>
    /// Time source for the post-split stand-off window. Defaults to
    /// <see cref="TimeProvider.System"/>. Tests substitute an alternative
    /// <see cref="TimeProvider"/> so cooldown expiry is driven deterministically
    /// rather than by a wall-clock wait.
    /// </summary>
    internal TimeProvider TimeProvider { get; set; } = TimeProvider.System;

    private IGrainTimer? _timer;
    private bool _running;

    /// <summary>
    /// This activation's access to estate load shedding (epic #6907, item
    /// #6915): admitting a new fold defers while a storage target the tree's
    /// maintenance touches is shedding. A fold already in flight is driven as
    /// usual.
    /// </summary>
    private readonly EstateMaintenanceShedding _foldShedding = new(context);

    /// <summary>
    /// When the fold this tree's sweeps keep selecting was first deferred, or
    /// <see langword="null"/>. Carried only from one sweep to the next sweep
    /// that defers it again: a sweep with no fold to admit clears it.
    /// Activation memory only.
    /// </summary>
    private DateTimeOffset? _foldDeferredSince;

    /// <summary>The fold deferral stamp. Test seam.</summary>
    internal DateTimeOffset? FoldDeferredSinceForTests => _foldDeferredSince;

    /// <summary>
    /// Whether this activation's keepalive reminder is known to be registered.
    /// False after a registration attempt faulted, so the next sweep tick
    /// retries it (#3682).
    /// </summary>
    private bool _keepaliveRegistered;

    /// <summary>
    /// The most recent sweep's live load measurements. Deliberately not
    /// persisted: a skew ratio is an observation of traffic happening now, and
    /// replaying a pre-restart one would be a claim about load the silo did not
    /// see. A reactivated orchestrator reports zero here until its first sweep.
    /// </summary>
    private double _lastSkewRatio;
    private double _lastMedianOpsPerSecond;
    private int _lastInFlight;
    private int _lastPhysicalShardCount;
    private int _lastBaseShardCount;

    /// <summary>
    /// The logical map version at which <see cref="AliasFoldRoutingRepair"/>
    /// last found nothing that could need repair, so later sweeps skip the check
    /// until the map moves.
    /// </summary>
    private long? _aliasRoutingSettledVersion;

    /// <summary>
    /// How long an activation that stood down for an alias target answers arming
    /// calls without re-checking (issue #6097). The tree's routers are stateless
    /// workers whose every new activation arms this orchestrator, so without the
    /// latch each one would cost a sweep.
    /// </summary>
    internal static readonly TimeSpan AliasStandDownRecheckInterval = TimeSpan.FromMinutes(15);

    /// <summary>
    /// UTC instant before which an arming call on a stood-down alias target
    /// returns at once. <see cref="DateTime.MinValue"/> on a fresh activation, so
    /// its first arming call re-checks.
    /// </summary>
    private DateTime _aliasStandDownRecheckAfterUtc = DateTime.MinValue;

    /// <inheritdoc />
    public async Task EnsureRunningAsync()
    {
        if (_running) return;

        // Deliberately not latched while healing is switched off, so flipping
        // the kill switch back on takes effect on the next call rather than
        // requiring a reactivation. The disabled path registers no reminder and
        // starts no timer, so it costs nothing to re-evaluate.
        //
        // INVARIANT (load-bearing for [AlwaysInterleave] on the interface,
        // #2218): there must be no await between the `if (_running) return;`
        // guard above and `_running = true;` below. This ShardHealingEnabled
        // check may sit between them only because `Options` is a synchronous
        // property and so introduces no turn boundary; a call admitted while a
        // healing sweep holds the turn must observe `_running == true` and return
        // at the guard. Introducing an await here would admit a second caller
        // into the body. The alias stand-down check below is synchronous for the
        // same reason.
        if (!Options.ShardHealingEnabled) return;

        // A copy its owner aliases stays stood down (issue #6097): until the
        // recheck latch lapses an arming call does nothing at all.
        var standingDown = state.State.AliasStandDownOwner is not null;
        if (standingDown && TimeProvider.GetUtcNow().UtcDateTime < _aliasStandDownRecheckAfterUtc) return;

        _running = true;

        // The sweep timer is armed BEFORE the keepalive is registered, and a
        // failed registration does not disarm it (#3682). `_running` is latched
        // above, so if the timer came second a registration fault - typically
        // Orleans' reminder service still initializing, which waits ~20s and
        // then throws - would leave this activation claiming to run with nothing
        // sweeping, and every later call would return at the guard. A tree armed
        // only by activation (one that serves only reads) then never healed.
        // The keepalive only re-activates the orchestrator after collection;
        // the timer is the work, so it must not depend on the keepalive.
        if (_timer is null) StartTimer();

        // A stood-down alias target only re-checks: its next sweep either stands
        // down again or clears the record, and only then is the keepalive
        // registered (see OnTimerTickAsync).
        if (standingDown) return;

        try
        {
            await RegisterKeepaliveAsync();
        }
        catch (Exception ex) when (ReminderServiceReadiness.IsStillInitializing(ex))
        {
            // Transient by Orleans' own contract. The sweep is running, so the
            // caller's request has been met; the next sweep tick retries the
            // registration (see OnTimerTickAsync).
            logger.LogDebug(
                "Deferred the shard-healing keepalive reminder for tree {TreeId}: reminder service still initializing; the next sweep retries it.",
                TreeId);
        }
    }

    private async Task RegisterKeepaliveAsync()
    {
        await reminderRegistry.RegisterOrUpdateReminder(
            callingGrainId: context.GrainId,
            reminderName: KeepaliveReminderName,
            dueTime: TimeSpan.FromMinutes(1),
            period: TimeSpan.FromMinutes(1));
        _keepaliveRegistered = true;
    }

    /// <inheritdoc />
    public async Task StopAsync()
    {
        _timer?.Dispose();
        _timer = null;
        _running = false;
        _keepaliveRegistered = false;

        try
        {
            var reminder = await reminderRegistry.GetReminder(context.GrainId, KeepaliveReminderName);
            if (reminder is not null)
                await reminderRegistry.UnregisterReminder(context.GrainId, reminder);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to unregister shard-healing reminder for tree {TreeId}", TreeId);
        }

        this.DeactivateOnIdle();
    }

    /// <summary>
    /// Stands down for a tree its <paramref name="owner"/> aliases (issues #6083,
    /// #6097). Unlike <see cref="StopAsync"/> the stand-down is recorded durably
    /// and the activation is kept, so neither a later arming call on this
    /// activation nor a fresh activation re-registers the keepalive: each
    /// re-checks with one sweep at most once per
    /// <see cref="AliasStandDownRecheckInterval"/>, and the reminder is only
    /// touched when one may exist.
    /// </summary>
    private async Task StandDownForAliasOwnerAsync(string owner)
    {
        _timer?.Dispose();
        _timer = null;
        _running = false;
        _aliasStandDownRecheckAfterUtc = TimeProvider.GetUtcNow().UtcDateTime + AliasStandDownRecheckInterval;

        var firstStandDown = !string.Equals(state.State.AliasStandDownOwner, owner, StringComparison.Ordinal);
        var reminderMayExist = firstStandDown || _keepaliveRegistered;
        _keepaliveRegistered = false;

        if (firstStandDown)
        {
            logger.LogInformation(
                "Standing the shard-healing orchestrator for tree {TreeId} down: tree {Owner} routes through it, so its shards are healed through that tree.",
                TreeId, owner);

            var previous = state.State.AliasStandDownOwner;
            state.State.AliasStandDownOwner = owner;
            try
            {
                await state.WriteStateAsync();
            }
            catch (Exception ex)
            {
                // Reverted so the next stand-down retries the write; this
                // activation's latch still holds meanwhile.
                state.State.AliasStandDownOwner = previous;
                logger.LogWarning(ex, "Failed to record the alias stand-down of the shard-healing orchestrator for tree {TreeId}", TreeId);
            }
        }

        if (!reminderMayExist) return;

        try
        {
            var reminder = await reminderRegistry.GetReminder(context.GrainId, KeepaliveReminderName);
            if (reminder is not null)
                await reminderRegistry.UnregisterReminder(context.GrainId, reminder);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to unregister shard-healing reminder for tree {TreeId}", TreeId);
        }
    }

    /// <summary>
    /// Clears the alias stand-down once the tree is no longer an alias target,
    /// so the sweep that observed it registers the keepalive again.
    /// </summary>
    private async Task ClearAliasStandDownAsync()
    {
        var previous = state.State.AliasStandDownOwner;
        state.State.AliasStandDownOwner = null;
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            state.State.AliasStandDownOwner = previous;
            throw;
        }

        _aliasStandDownRecheckAfterUtc = DateTime.MinValue;
        logger.LogInformation(
            "Tree {TreeId} is no longer routed through by tree {Owner}; its shard-healing orchestrator resumes.",
            TreeId, previous);
    }

    /// <inheritdoc />
    public async Task ReceiveReminder(string reminderName, TickStatus status)
    {
        if (reminderName != KeepaliveReminderName) return;
        if (!Options.ShardHealingEnabled) return;

        // Defensively re-register the keepalive if the current period drifts
        // from the configured value, matching the hot-shard monitor: a
        // stale-period reminder that survived an option change or an Orleans
        // upgrade would otherwise silently slow healing down.
        var desired = TimeSpan.FromMinutes(1);
        if (status.Period != desired)
        {
            await reminderRegistry.RegisterOrUpdateReminder(
                callingGrainId: context.GrainId,
                reminderName: KeepaliveReminderName,
                dueTime: desired,
                period: desired);
        }

        if (_timer is null) StartTimer();
        _running = true;
        _keepaliveRegistered = true;
    }

    private void StartTimer()
    {
        var period = Options.ShardHealingInterval;
        if (period <= TimeSpan.Zero) period = LatticeOptions.DefaultShardHealingInterval;
        _timer = this.RegisterGrainTimer(
            OnTimerTickAsync,
            new GrainTimerCreationOptions(dueTime: period, period: period));
    }

    private async Task OnTimerTickAsync(CancellationToken ct)
    {
        try
        {
            await RunHealingPassAsync();
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Shard-healing pass failed for tree {TreeId}", TreeId);
        }

        // After the pass, not before it: a registration inside the reminder
        // service's startup window can wait ~20s, and the sweep must not. A pass
        // that stood the orchestrator down, or found the tree still an alias
        // target, must not leave a keepalive behind (issue #6097).
        if (_keepaliveRegistered || !_running || state.State.AliasStandDownOwner is not null) return;
        try
        {
            await RegisterKeepaliveAsync();
        }
        catch (Exception ex) when (ReminderServiceReadiness.IsStillInitializing(ex))
        {
            logger.LogDebug(
                "Shard-healing keepalive reminder for tree {TreeId} still deferred: reminder service still initializing.",
                TreeId);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to register the shard-healing keepalive reminder for tree {TreeId}; the next sweep retries it.", TreeId);
        }
    }

    /// <inheritdoc />
    public Task<ShardHealingReport> GetHealingReportAsync() => Task.FromResult(new ShardHealingReport
    {
        Decision = state.State.LastDecision,
        PhysicalShardCount = _lastPhysicalShardCount,
        BaseShardCount = _lastBaseShardCount,
        Backlog = state.State.LastBacklog,
        SkewRatio = _lastSkewRatio,
        MedianShardOpsPerSecond = _lastMedianOpsPerSecond,
        InFlightConsolidations = _lastInFlight,
        ObservedAtTicks = state.State.LastObservedAtTicks,
    });

    /// <inheritdoc />
    public Task<int[]> GetInFlightDonorShardIndicesAsync()
        => Task.FromResult(state.State.InFlightDonorShardIndices.ToArray());

    /// <inheritdoc />
    public async Task RunHealingPassAsync()
    {
        var options = Options;
        var policy = ShardHealingPolicy.FromOptions(options);
        var nowUtc = TimeProvider.GetUtcNow().UtcDateTime;

        // The fold deferral stamp survives only into a sweep that defers the
        // fold again; every other outcome of this sweep means no fold is owed
        // any more, so a stale stamp never jumps a later episode's queue.
        var foldDeferredSince = _foldDeferredSince;
        _foldDeferredSince = null;

        // Structural observation. The routing map and the tree's pinned base
        // shard count are all the cheap clauses need, so a healthy tree never
        // reaches a single shard grain. The map read goes through the silo's
        // bounded registry path: this orchestrator is birthed once per tree, so
        // an un-gated read here is one of the two terms in the cold-start fan-in
        // product that RegistryFanInGate exists to bound.
        //
        // The resolve never registers (issue #4219): a sweep observes a tree and
        // must not recreate one. A purged tree stops this orchestrator instead of
        // being swept; a tree that was never created is merely skipped, because
        // its first write still needs a running orchestrator.
        //
        // One entry read serves the options, the map and the physical id: the
        // map and the alias are projections of the same registry row, so the
        // sweep pays one bounded registry call where it used to pay three.
        var observed = await optionsResolver.ResolveWithEntryIfRegisteredAsync(TreeId);
        if (observed is not { } registered)
        {
            if (await grainFactory.GetGrain<ITreeDeletionGrain>(TreeId).HoldsCompletedPurgeAsync())
                await StopAsync();
            return;
        }
        var (resolved, entry) = registered;

        // A copy another tree aliases is healed through that tree, whose row is
        // the routing map. This orchestrator is armed when a restore or resize
        // activates the copy's own router, and folding under the copy's id would
        // commit onto a row nothing routes by (issue #6083), so it stands down -
        // durably, so the copy's next router activation does not re-arm it
        // (issue #6097).
        if (await ShardMapCommitFence.IsAliasTargetAsync(grainFactory.GetLatticeRegistry(), entry, TreeId))
        {
            await StandDownForAliasOwnerAsync(entry!.DerivedFrom!);
            return;
        }

        if (state.State.AliasStandDownOwner is not null)
            await ClearAliasStandDownAsync();

        // Repair routing left behind by a fold that, before #6083 was fixed,
        // committed onto the alias target's row instead of this one. Settled once
        // per map version, so a healthy aliased tree pays one extra registry read
        // per activation rather than per sweep.
        if (entry?.PhysicalTreeId is not null && entry.ShardMap?.Version != _aliasRoutingSettledVersion)
        {
            var repair = await AliasFoldRoutingRepair.RepairAsync(grainFactory, TreeId, entry, logger);
            if (repair.SlotsRepaired > 0)
            {
                observed = await optionsResolver.ResolveWithEntryIfRegisteredAsync(TreeId);
                if (observed is not { } repairedRow) return;
                (resolved, entry) = repairedRow;
            }
            else if (repair.Settled)
            {
                _aliasRoutingSettledVersion = entry.ShardMap?.Version;
            }
        }

        var map = entry?.ShardMap
            ?? ShardMap.GetOrCreateDefaultShared(LatticeConstants.DefaultVirtualShardCount, resolved.ShardCount);
        var physicalShards = map.GetPhysicalShardIndices();
        var shardCount = physicalShards.Count;
        var baseShardCount = resolved.ShardCount;

        _lastPhysicalShardCount = shardCount;
        _lastBaseShardCount = baseShardCount;

        if (ShardHealingDecisionCore.DecideStructural(shardCount, baseShardCount, in policy) is { } structural)
        {
            // A structurally-settled sweep has, by construction, no fold to
            // drive and none to admit, so the live load fields keep their last
            // real measurement rather than being zeroed by a cheap pass. The
            // in-flight count is read from durable state, which stays accurate
            // without an RPC - it matters when healing is switched off while a
            // fold is still running.
            _lastInFlight = state.State.InFlightDonorShardIndices.Count;
            await PublishAsync(structural, shardCount, baseShardCount, nowUtc);
            return;
        }

        var physicalTreeId = entry?.PhysicalTreeId ?? TreeId;

        // Reconcile the persisted in-flight set before anything else: it is
        // bounded by MaxConcurrentShardConsolidations, it is what a reactivated
        // orchestrator resumes from, and its size is an input to the decision.
        var inFlight = await ReconcileInFlightFoldsAsync(physicalTreeId);
        _lastInFlight = inFlight;

        // Load observation. Only an over-split tree pays for this.
        bool inTreeMaintenance;

        // The coordinators are probed directly rather than through the four
        // ILattice status verbs, which only forward to them after a gate check
        // this in-silo pass would bypass anyway - see TreeMaintenanceProbe. The
        // system-origin scope is kept, following HotShardMonitorGrain's sampling
        // pass, so a future gated status read cannot silently fail this
        // timer-driven pass (which runs with no caller identity) and disable
        // healing on exactly the trees that need it. AccessGateSystemOrigin is a
        // reserved capability key that LatticeCapabilityStrippingCallFilter
        // strips from any genuine external client, so it cannot be forged
        // inbound and only ever marks in-silo library machinery such as this.
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            inTreeMaintenance = await TreeMaintenanceProbe.IsMaintenanceInFlightAsync(grainFactory, TreeId);
        }

        var sample = await ObserveLoadAsync(physicalTreeId, physicalShards, shardCount, inTreeMaintenance);
        sample = sample with
        {
            PhysicalShardCount = shardCount,
            BaseShardCount = baseShardCount,
            InFlightConsolidations = inFlight,
            InCooldown = state.State.CooldownUntilUtc is { } until && nowUtc < until,
        };

        _lastSkewRatio = sample.SkewRatio;
        _lastMedianOpsPerSecond = sample.MedianShardOpsPerSecond;

        // Observing a split arms the time-domain half of the hysteresis: after
        // a split the tree's shape has just changed, so healing stands off
        // until the new shape has had time to settle. Recorded before the
        // decision so the very sweep that saw the split also starts the window.
        if (sample.IsSplitting && options.ShardHealingCooldown > TimeSpan.Zero)
            state.State.CooldownUntilUtc = options.ShardHealingCooldown >= DateTime.MaxValue - nowUtc
                ? DateTime.MaxValue
                : nowUtc + options.ShardHealingCooldown;

        var decision = ShardHealingDecisionCore.Decide(in sample, in policy);

        // Backpressure yields completely: healing neither admits a new fold nor
        // pushes an existing one along, so the only work left on the tree is
        // whatever the fold's own coordinator does on its background cadence.
        // That is what makes healing invisible to a user issuing queries.
        if (decision != ShardHealingDecision.Backpressure)
            await DriveInFlightFoldsAsync(physicalTreeId);

        if (decision == ShardHealingDecision.Admitted)
            decision = await AdmitNextFoldAsync(map, physicalTreeId, foldDeferredSince);

        await PublishAsync(decision, shardCount, baseShardCount, nowUtc);
    }

    /// <summary>
    /// Polls every fold this orchestrator believes is in flight, drops the
    /// ones that have finished or been abandoned, and returns how many remain.
    /// <para>
    /// Bounded by <see cref="LatticeOptions.MaxConcurrentShardConsolidations"/>
    /// rather than by the tree's shard count, which is what lets a
    /// thousand-shard tree be reconciled in a couple of calls instead of a
    /// thousand.
    /// </para>
    /// </summary>
    private async Task<int> ReconcileInFlightFoldsAsync(string physicalTreeId)
    {
        var tracked = state.State.InFlightDonorShardIndices;
        _inFlightSurvivors.Clear();
        if (tracked.Count == 0) return 0;

        var completed = 0;
        for (var i = tracked.Count - 1; i >= 0; i--)
        {
            var donor = tracked[i];
            ShardConsolidationProgress progress;
            try
            {
                progress = await GetFoldProgressAsync(physicalTreeId, donor);
            }
            catch (Exception ex)
            {
                // A coordinator that cannot be reached this sweep is not
                // evidence its fold finished. Keep tracking it: dropping it
                // here would let the orchestrator admit a second fold against a
                // tree already doing one. Its survivor stays unknown, which the
                // admission path treats as a reason to wait rather than guess.
                logger.LogDebug(ex,
                    "Could not read consolidation progress for donor shard {DonorShardIndex} of tree {TreeId}",
                    donor, TreeId);
                _inFlightSurvivors.Add(UnknownSurvivor);
                continue;
            }

            if (progress.InProgress)
            {
                // A fold saved by an earlier version may have no motor (issue #6969).
                ConsolidationGrain(donor).EnsureDrivenAsync().Ignore();
                LegacyConsolidationGrain(physicalTreeId, donor)?.EnsureDrivenAsync().Ignore();
                _inFlightSurvivors.Add(progress.SurvivorShardIndex);
                continue;
            }

            tracked.RemoveAt(i);
            completed++;
            logger.LogInformation(
                "Consolidation of donor shard {DonorShardIndex} onto shard {SurvivorShardIndex} for tree {TreeId} finished (complete={Complete}, cancelled={Cancelled}, entriesDrained={EntriesDrained})",
                donor, progress.SurvivorShardIndex, TreeId, progress.Complete, progress.Cancelled, progress.EntriesDrained);
        }

        // The reverse walk above appends survivors in reverse tracked order and
        // skips the entries it removed, so restore the index alignment the
        // admission and projection paths rely on.
        _inFlightSurvivors.Reverse();

        if (completed > 0) await WriteStateAsync();
        return tracked.Count;
    }

    /// <summary>
    /// Sentinel survivor index for a tracked fold whose coordinator could not
    /// be polled this sweep. Distinct from every real physical shard index,
    /// which is non-negative.
    /// </summary>
    private const int UnknownSurvivor = -1;

    /// <summary>
    /// Pushes each in-flight fold forward by one bounded pass. The
    /// consolidation coordinator is also driven by its own reminder-anchored
    /// phase timer, so this is an accelerant rather than the only motor: it
    /// makes healing progress at the orchestrator's cadence and is idempotent
    /// if the two overlap.
    /// </summary>
    private async Task DriveInFlightFoldsAsync(string physicalTreeId)
    {
        var tracked = state.State.InFlightDonorShardIndices;
        for (var i = 0; i < tracked.Count; i++)
        {
            var donor = tracked[i];
            try
            {
                await ConsolidationGrain(donor).RunConsolidationPassAsync();
                if (LegacyConsolidationGrain(physicalTreeId, donor) is { } legacy)
                    await legacy.RunConsolidationPassAsync();
            }
            catch (Exception ex)
            {
                // Every phase transition is persisted before the next runs, so
                // a failed pass loses no progress; the next sweep resumes from
                // the same boundary.
                logger.LogDebug(ex,
                    "Consolidation pass failed for donor shard {DonorShardIndex} of tree {TreeId}",
                    donor, TreeId);
            }
        }
    }

    /// <summary>
    /// Selects and starts the next fold, returning the decision actually
    /// reached: <see cref="ShardHealingDecision.Admitted"/> when a fold was
    /// started, <see cref="ShardHealingDecision.NoFoldablePair"/> when the
    /// map offered none this sweep, or
    /// <see cref="ShardHealingDecision.EstateLoadShedding"/> when a storage
    /// target the fold would touch is shedding estate load and its admission is
    /// deferred (epic #6907, item #6915). A deferred fold records nothing; the
    /// next sweep re-plans and asks again, carrying the deferral stamp, so the
    /// fold is admitted once it is overdue.
    /// </summary>
    private async Task<ShardHealingDecision> AdmitNextFoldAsync(
        ShardMap map, string physicalTreeId, DateTimeOffset? foldDeferredSince)
    {
        var tracked = state.State.InFlightDonorShardIndices;

        // A tracked fold whose coordinator could not be polled leaves the
        // orchestrator without a survivor to reserve, so it cannot know which
        // pair is safe. Wait a sweep rather than guess.
        for (var i = 0; i < _inFlightSurvivors.Count; i++)
        {
            if (_inFlightSurvivors[i] == UnknownSurvivor) return ShardHealingDecision.NoFoldablePair;
        }

        // Plan against the map the in-flight folds will leave behind rather
        // than the one they started from. Re-pointing a fold's donor slots onto
        // its survivor is exactly the routing swap that fold is going to
        // commit, so the projection both removes the donor from selection - it
        // must not be picked twice - and makes the planner choose the pair that
        // will be cheapest next, instead of one it is about to invalidate.
        var planningMap = tracked.Count == 0 ? map : ProjectInFlightFolds(map);

        if (!ShardConsolidationPlanner.TryPlanNext(planningMap, out var plan))
            return ShardHealingDecision.NoFoldablePair;

        // The projection cannot hide an in-flight fold's survivor, which is
        // still a live shard. Folding a shard that is concurrently absorbing
        // another would have it draining and absorbing at once, so the pair is
        // refused rather than serialised: the next sweep re-plans against a map
        // in which that fold has committed.
        for (var i = 0; i < _inFlightSurvivors.Count; i++)
        {
            var survivor = _inFlightSurvivors[i];
            if (plan.DonorShardIndex == survivor || plan.SurvivorShardIndex == survivor)
                return ShardHealingDecision.NoFoldablePair;
        }

        // Estate load shedding defers admitting the fold, before anything is
        // recorded or started; folds already in flight were driven above.
        using var admission = await _foldShedding.AdmitTreeWorkAsync(
            EstateWorkKind.ShardHealingFold, physicalTreeId, optionsResolver, foldDeferredSince);
        if (!admission.MayRun)
        {
            _foldDeferredSince = admission.DeferredSince;
            return ShardHealingDecision.EstateLoadShedding;
        }

        // Record the intent BEFORE issuing the start, so the durable state can
        // only ever over-count folds, never under-count them. An over-count is
        // self-healing: the next reconcile finds the coordinator idle and drops
        // the entry. An under-count is not, because the orchestrator would then
        // admit a second fold while the forgotten one was still draining and
        // quietly exceed the concurrency cap it exists to enforce.
        tracked.Add(plan.DonorShardIndex);
        _inFlightSurvivors.Add(plan.SurvivorShardIndex);
        await WriteStateAsync();

        try
        {
            await ConsolidationGrain(plan.DonorShardIndex).StartAsync(plan.SurvivorShardIndex);
        }
        catch (InvalidOperationException ex) when (ex is not ILatticeDomainFault)
        {
            // The coordinator is busy on a different survivor, or a split is in
            // flight on one of the pair. Both are transient and both are the
            // coordinator correctly refusing to be re-aimed; retry next sweep.
            tracked.RemoveAt(tracked.Count - 1);
            _inFlightSurvivors.RemoveAt(_inFlightSurvivors.Count - 1);
            await WriteStateAsync();

            logger.LogDebug(ex,
                "Could not start consolidation of donor shard {DonorShardIndex} onto shard {SurvivorShardIndex} for tree {TreeId}",
                plan.DonorShardIndex, plan.SurvivorShardIndex, TreeId);
            return ShardHealingDecision.NoFoldablePair;
        }

        logger.LogInformation(
            "Admitted consolidation of donor shard {DonorShardIndex} onto shard {SurvivorShardIndex} for tree {TreeId} ({SlotCount} virtual slots fold)",
            plan.DonorShardIndex, plan.SurvivorShardIndex, TreeId, plan.DonorSlots.Length);

        return ShardHealingDecision.Admitted;
    }

    /// <summary>
    /// Survivor index of each tracked in-flight fold, index-aligned with
    /// <see cref="ShardHealingOrchestratorState.InFlightDonorShardIndices"/>
    /// and rebuilt from each coordinator's own progress record on every
    /// reconcile.
    /// <para>
    /// Deliberately not persisted: the durable record of a fold's survivor
    /// lives in that fold's coordinator, which is the only place it can be
    /// correct after a crash, so duplicating it here would create a second copy
    /// that could disagree. A reactivated orchestrator repopulates the list on
    /// its first sweep, before any admission decision reads it.
    /// </para>
    /// </summary>
    private readonly List<int> _inFlightSurvivors = [];

    /// <summary>
    /// Builds the routing map the tree will have once every in-flight fold
    /// commits, by re-pointing each tracked donor's slots onto its survivor.
    /// <para>
    /// Allocates one slot array, and only on a sweep that is admitting a fold
    /// while another is already in flight - never on the steady-state observe
    /// path, and never at all under the default
    /// <see cref="LatticeOptions.MaxConcurrentShardConsolidations"/> of one.
    /// </para>
    /// </summary>
    private ShardMap ProjectInFlightFolds(ShardMap map)
    {
        var source = map.Slots;
        var projected = new int[source.Length];
        Array.Copy(source, projected, source.Length);

        var tracked = state.State.InFlightDonorShardIndices;
        var pairs = Math.Min(tracked.Count, _inFlightSurvivors.Count);
        for (var i = 0; i < pairs; i++)
        {
            var donor = tracked[i];
            var survivor = _inFlightSurvivors[i];
            if (survivor == UnknownSurvivor) continue;
            for (var slot = 0; slot < projected.Length; slot++)
            {
                if (projected[slot] == donor) projected[slot] = survivor;
            }
        }

        return new ShardMap { Slots = projected, Version = map.Version };
    }

    /// <summary>
    /// Polls every physical shard's hotness and split status and reduces them
    /// to the tree-level statistics the decision needs. The rates are computed
    /// with <see cref="ShardSplitAdmissionCore"/>'s own functions, so the
    /// healer and the splitter cannot form different views of the same tree.
    /// </summary>
    private async Task<ShardHealingSample> ObserveLoadAsync(
        string physicalTreeId,
        IReadOnlyList<int> physicalShards,
        int shardCount,
        bool inTreeMaintenance)
    {
        // One sampling call per shard returns hotness, split, and pending-bulk
        // status together (three calls per shard before).
        var statusTasks = new Task<ShardSamplingStatus>[shardCount];

        for (var i = 0; i < shardCount; i++)
        {
            var shard = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{physicalShards[i]}");
            statusTasks[i] = shard.GetSamplingStatusAsync();
        }

        await Task.WhenAll(statusTasks);

        var isSplitting = false;
        for (var i = 0; i < shardCount; i++)
        {
            if (statusTasks[i].Result.IsSplitting) { isSplitting = true; break; }
        }

        if (!inTreeMaintenance)
        {
            for (var i = 0; i < shardCount; i++)
            {
                // A pending bulk graft mutates topology in ways a fold cannot
                // interleave with, exactly as it suppresses an adaptive split.
                if (statusTasks[i].Result.HasPendingBulkOperation) { inTreeMaintenance = true; break; }
            }
        }

        // Two contiguous halves of one rented buffer: the per-shard rates, and
        // a scratch copy the median sort may reorder in place.
        var rateBuffer = ArrayPool<double>.Shared.Rent(shardCount * 2);
        try
        {
            var rates = rateBuffer.AsSpan(0, shardCount);
            var scratch = rateBuffer.AsSpan(shardCount, shardCount);
            var maxRate = 0d;
            for (var i = 0; i < shardCount; i++)
            {
                var hotness = statusTasks[i].Result.Hotness;
                var rate = ShardSplitAdmissionCore.ComputeRate(hotness.Reads, hotness.Writes, hotness.Window);
                rates[i] = rate;
                if (rate > maxRate) maxRate = rate;
            }

            rates.CopyTo(scratch);
            var medianRate = ShardSplitAdmissionCore.ComputeMedianRate(scratch);

            return new ShardHealingSample
            {
                SkewRatio = ShardSplitAdmissionCore.ComputeSkewRatio(maxRate, medianRate),
                MedianShardOpsPerSecond = medianRate,
                IsSplitting = isSplitting,
                InTreeMaintenance = inTreeMaintenance,
            };
        }
        finally
        {
            ArrayPool<double>.Shared.Return(rateBuffer);
        }
    }

    /// <summary>
    /// Publishes the sweep's decision and the tree's healing backlog, and
    /// persists them when they moved.
    /// <para>
    /// State is flushed only on a material change - the decision or the
    /// backlog - rather than once per sweep, so a settled tree costs no storage
    /// write per tick. The in-memory copy is always current; only the durable
    /// copy lags, and only by observations that changed nothing.
    /// </para>
    /// <para>
    /// A sweep whose fold estate load shedding deferred is not flushed at all:
    /// the deferral exists because the storage this write would land on is
    /// saturated, and it is transient. The in-memory report shows it, and the
    /// next sweep that reaches any other decision persists that one.
    /// </para>
    /// </summary>
    private async Task PublishAsync(ShardHealingDecision decision, int shardCount, int baseShardCount, DateTime nowUtc)
    {
        var backlog = ShardHealingDecisionCore.ComputeBacklog(shardCount, baseShardCount);
        var changed = state.State.LastDecision != decision || state.State.LastBacklog != backlog;

        state.State.LastDecision = decision;
        state.State.LastBacklog = backlog;
        state.State.LastObservedAtTicks = nowUtc.Ticks;

        var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(TreeId));
        var tenantTag = LatticeTenantLabel.ForTree(TreeId);
        LatticeMetrics.ShardHealingBacklog.Record(backlog, treeTag, tenantTag);
        LatticeMetrics.ShardHealingDecisions.Add(1, treeTag, DecisionTag(decision), tenantTag);

        if (changed && decision != ShardHealingDecision.EstateLoadShedding) await WriteStateAsync();
    }

    /// <summary>
    /// Maps a decision onto its pre-allocated metric tag, so publishing a
    /// per-sweep decision never allocates a tag on the observe path.
    /// </summary>
    private static KeyValuePair<string, object?> DecisionTag(ShardHealingDecision decision) => decision switch
    {
        ShardHealingDecision.Admitted => LatticeMetrics.HealingAdmittedDecisionTag,
        ShardHealingDecision.Disabled => LatticeMetrics.HealingDisabledDecisionTag,
        ShardHealingDecision.AdmissionClosed => LatticeMetrics.HealingAdmissionClosedDecisionTag,
        ShardHealingDecision.NotOverSplit => LatticeMetrics.HealingNotOverSplitDecisionTag,
        ShardHealingDecision.SkewedLoad => LatticeMetrics.HealingSkewedLoadDecisionTag,
        ShardHealingDecision.SplitInFlight => LatticeMetrics.HealingSplitInFlightDecisionTag,
        ShardHealingDecision.TreeMaintenance => LatticeMetrics.HealingTreeMaintenanceDecisionTag,
        ShardHealingDecision.Cooldown => LatticeMetrics.HealingCooldownDecisionTag,
        ShardHealingDecision.Backpressure => LatticeMetrics.HealingBackpressureDecisionTag,
        ShardHealingDecision.AtCapacity => LatticeMetrics.HealingAtCapacityDecisionTag,
        ShardHealingDecision.NoFoldablePair => LatticeMetrics.HealingNoFoldablePairDecisionTag,
        ShardHealingDecision.EstateLoadShedding => LatticeMetrics.HealingEstateLoadSheddingDecisionTag,
        _ => LatticeMetrics.HealingNotObservedDecisionTag,
    };

    /// <summary>
    /// The consolidation coordinator for <paramref name="donorShardIndex"/>,
    /// keyed by the logical tree id exactly as <c>TreeReshardGrain</c> keys its
    /// folds, so the coordinator binds the physical tree itself and commits onto
    /// the logical row that routing reads. Keyed by the physical id, as it was
    /// before issue #6083, a fold of an aliased tree committed onto the copy's
    /// own row and left the logical map routing the folded slots to the retired
    /// donor. For an unaliased tree the two keys are the same grain.
    /// </summary>
    private ITreeShardConsolidationGrain ConsolidationGrain(int donorShardIndex)
        => grainFactory.GetGrain<ITreeShardConsolidationGrain>($"{TreeId}/{donorShardIndex}");

    /// <summary>
    /// The coordinator a fold admitted before issue #6083 was fixed ran under on
    /// an aliased tree, keyed by the physical id; <see langword="null"/> when the
    /// tree is unaliased and the key is the logical one. Polled and driven only
    /// so such a fold keeps counting against admission until it ends: the commit
    /// fence now refuses its swap, so it abandons before anything irreversible.
    /// </summary>
    private ITreeShardConsolidationGrain? LegacyConsolidationGrain(string physicalTreeId, int donorShardIndex)
        => string.Equals(physicalTreeId, TreeId, StringComparison.Ordinal)
            ? null
            : grainFactory.GetGrain<ITreeShardConsolidationGrain>($"{physicalTreeId}/{donorShardIndex}");

    /// <summary>
    /// The progress of the tracked fold of <paramref name="donorShardIndex"/>: the
    /// logical-keyed coordinator's, or, when that one is not running, a still
    /// running legacy physical-keyed coordinator's (see
    /// <see cref="LegacyConsolidationGrain"/>).
    /// </summary>
    private async Task<ShardConsolidationProgress> GetFoldProgressAsync(string physicalTreeId, int donorShardIndex)
    {
        var progress = await ConsolidationGrain(donorShardIndex).GetProgressAsync();
        if (progress.InProgress || LegacyConsolidationGrain(physicalTreeId, donorShardIndex) is not { } legacy)
            return progress;

        var legacyProgress = await legacy.GetProgressAsync();
        return legacyProgress.InProgress ? legacyProgress : progress;
    }

    /// <summary>
    /// Persists scheduling state, treating a storage failure as a warning
    /// rather than a fault. Healing is best-effort background repair: failing
    /// the sweep would achieve nothing the next sweep does not, and the durable
    /// record of every fold already lives in its own coordinator.
    /// <para>
    /// A dropped write can therefore leave the durable in-flight set stale, and
    /// the admission path is ordered so that staleness is always in the safe
    /// direction: intent is recorded before a fold is started, so a lost write
    /// can only make the orchestrator believe in a fold that is not running -
    /// which the next reconcile discovers and clears - never the reverse.
    /// </para>
    /// </summary>
    private async Task WriteStateAsync()
    {
        try
        {
            await state.WriteStateAsync();
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to persist shard-healing state for tree {TreeId}", TreeId);
        }
    }
}
