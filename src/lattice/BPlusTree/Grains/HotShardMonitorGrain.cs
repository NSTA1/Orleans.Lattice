using System.Buffers;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Per-tree autonomic monitor for adaptive shard splitting.
/// <para>
/// The monitor is started lazily by <c>LatticeGrain</c> on the first write
/// to a tree and re-activates on silo restart via a keepalive reminder. On
/// each tick it polls every physical shard's <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetSamplingStatusAsync"/>
/// in parallel, computes ops-per-second, and triggers splits on up to
/// <see cref="LatticeOptions.MaxConcurrentAutoSplits"/> of the hottest
/// eligible shards in parallel.
/// </para>
/// <para>
/// Suppression rules:
/// </para>
/// <list type="bullet">
/// <item><description><see cref="LatticeOptions.AutoSplitEnabled"/> is <c>false</c> - entire pass returns.</description></item>
/// <item><description>The tree is younger than <see cref="LatticeOptions.AutoSplitMinTreeAge"/> (since this monitor activated) - entire pass returns.</description></item>
/// <item><description>A resize, merge, or snapshot is in progress (<see cref="ILattice.IsResizeCompleteAsync"/> etc.) - entire pass returns.</description></item>
/// <item><description>Any physical shard has a pending bulk graft (<see cref="Orleans.Lattice.BPlusTree.ShardSamplingStatus.HasPendingBulkOperation"/>) - entire pass returns.</description></item>
/// <item><description>A shard is already donating slots through a split or consolidation fold - that shard is skipped and counts toward the in-flight cap.</description></item>
/// <item><description>The shard is in the per-shard cooldown window after a recent split - that shard is skipped.</description></item>
/// <item><description>The shard owns fewer than two virtual slots - that shard is skipped (nothing to subdivide).</description></item>
/// <item><description>The tree's load is uniform rather than skewed (<see cref="LatticeOptions.HotShardMinSkewRatio"/>) - no shard is a candidate, because splitting a uniformly loaded tree relieves nothing and only multiplies activations.</description></item>
/// <item><description>The shard holds fewer than <see cref="LatticeOptions.HotShardMinShardEntries"/> live entries - that shard is skipped (too little data to redistribute).</description></item>
/// <item><description>The tree has reached <see cref="LatticeOptions.MaxPhysicalShardsPerTree"/> physical shards - no further autonomic growth.</description></item>
/// <item><description><see cref="LatticeOptions.MaxConcurrentAutoSplits"/> in-flight shard migrations already running - no further splits this tick.</description></item>
/// <item><description><see cref="LatticeOptions.MaxClusterConcurrentAutoSplits"/> is set and the cluster-wide admission gate has no free slot (the aggregate in-flight ceiling across all trees is reached) - the affected candidates are deferred to a later tick.</description></item>
/// <item><description>A storage target the tree's maintenance touches is shedding estate load (epic #6907) - no new split is admitted (and no occupancy probe runs) until the target recovers or the deferral is overdue (<see cref="LatticeOptions.EstateLoadSheddingMaxDeferral"/>).</description></item>
/// </list>
/// Key format: <c>{treeId}</c>.
/// </summary>
internal sealed class HotShardMonitorGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    LatticeOptionsResolver optionsResolver,
    ILogger<HotShardMonitorGrain> logger,
    [PersistentState("hot-shard-monitor", LatticeOptions.StorageProviderName)]
    IPersistentState<HotShardMonitorState> state) : IHotShardMonitorGrain, IRemindable, IGrainBase
{
    private const string KeepaliveReminderName = "hot-shard-monitor";

    /// <summary>Well-known singleton key of the cluster-wide split admission gate.</summary>
    private const long ClusterSplitConcurrencyKey = 0;

    /// <summary>
    /// Multiple of the sampling interval used as the time-to-live for this
    /// monitor's cluster-gate heartbeat footprint. A generous window so a single
    /// missed sampling pass (or a brief reactivation gap) does not prematurely
    /// expire the tree's reported in-flight footprint; a silo that stops
    /// reporting entirely still has its share reclaimed within this window.
    /// </summary>
    private const int ClusterFootprintTtlSampleMultiple = 3;

    private string TreeId => context.GrainId.Key.ToString()!;
    private LatticeOptions Options => optionsMonitor.Get(TreeId);
    IGrainContext IGrainBase.GrainContext => context;

    /// <summary>
    /// Time source for the per-shard split cooldown window and the
    /// <see cref="LatticeOptions.AutoSplitMinTreeAge"/> grace period. Defaults
    /// to <see cref="TimeProvider.System"/>. Tests substitute an alternative
    /// <see cref="TimeProvider"/> to drive cooldown expiry deterministically
    /// without wall-clock waits.
    /// </summary>
    internal TimeProvider TimeProvider { get; set; } = TimeProvider.System;

    private IGrainTimer? _timer;
    private readonly Dictionary<int, DateTime> _shardCooldownUntilUtc = [];
    private bool _running;

    /// <summary>
    /// This activation's access to estate load shedding (epic #6907, item
    /// #6915): admitting new splits, and the monitor's own state writes, defer
    /// while a storage target they touch is shedding. Splits already draining
    /// run on their own coordinators and are unaffected, and so is the
    /// cluster-gate footprint.
    /// </summary>
    private readonly EstateMaintenanceShedding _splitShedding = new(context);

    /// <summary>
    /// When the splits this tree's passes keep selecting were first deferred, or
    /// <see langword="null"/>. Carried only from one pass to the next pass that
    /// defers them again. Activation memory only.
    /// </summary>
    private DateTimeOffset? _splitDeferredSince;

    /// <summary>
    /// When the monitor's pending activation-time write was first deferred, or
    /// <see langword="null"/>; cleared when the write is admitted. Activation
    /// memory only. The alias stand-down records are not deferred: they are
    /// routing-safety records written at most once per alias change, and a
    /// stand-down that went unrecorded would let every arming call re-arm the
    /// monitor and sample the copy again, costing more storage than it saves.
    /// </summary>
    private DateTimeOffset? _stateWriteDeferredSince;

    /// <summary>
    /// The activation time this activation observed first while shedding kept
    /// it from being persisted, so the
    /// <see cref="LatticeOptions.AutoSplitMinTreeAge"/> grace period runs from
    /// the first observation rather than restarting every pass.
    /// </summary>
    private DateTime? _unpersistedActivationUtc;

    /// <summary>The split deferral stamp. Test seam.</summary>
    internal DateTimeOffset? SplitDeferredSinceForTests => _splitDeferredSince;

    /// <summary>The state-write deferral stamp. Test seam.</summary>
    internal DateTimeOffset? StateWriteDeferredSinceForTests => _stateWriteDeferredSince;

    /// <summary>
    /// Whether this activation's keepalive reminder is known to be registered.
    /// False after a registration attempt faulted, so the next sampling tick
    /// retries it (#3713).
    /// </summary>
    private bool _keepaliveRegistered;

    /// <summary>
    /// The in-flight footprint this monitor last published to the cluster gate.
    /// Tracked so the no-ceiling path can stay edge-triggered: it reports while
    /// splits are in flight and issues exactly one further call to clear the
    /// footprint once they finish, rather than heartbeating an idle zero forever.
    /// It also tells an aborted pass whether it has an outstanding footprint to
    /// keep alive. Reset to zero on activation, which is safe because an
    /// unrefreshed footprint expires on its own.
    /// </summary>
    private int _reportedFootprint;

    /// <summary>
    /// The time-to-live to attach to this monitor's cluster-gate footprint:
    /// a generous multiple of the sampling interval, so a single missed pass does
    /// not prematurely expire it while a silo that stops reporting entirely still
    /// has its share reclaimed.
    /// </summary>
    private static TimeSpan FootprintTtl(LatticeOptions options)
    {
        var sampleInterval = options.HotShardSampleInterval;
        if (sampleInterval <= TimeSpan.Zero) sampleInterval = LatticeOptions.DefaultHotShardSampleInterval;
        return sampleInterval * ClusterFootprintTtlSampleMultiple;
    }

    /// <summary>
    /// Publishes this tree's in-flight footprint to the cluster gate on the
    /// no-ceiling path, where the gate makes no admission decision and exists
    /// only as the cluster's readable migration-activity source.
    /// <para>
    /// Never throws. The heartbeat is pure observability, but it sits upstream of
    /// the split triggers, so letting a transient gate failure escape would abort
    /// the pass and start no splits at all - a storage blip would silently cost
    /// the tree its elasticity. This mirrors the fail-open posture the reading
    /// side takes; a missed heartbeat costs at most a footprint that expires.
    /// </para>
    /// </summary>
    private async Task PublishFootprintAsync(int footprint, LatticeOptions options)
    {
        try
        {
            var gate = grainFactory.GetGrain<IClusterSplitConcurrencyGrain>(ClusterSplitConcurrencyKey);
            await gate.ReportInFlightAsync(TreeId, footprint, FootprintTtl(options));
            _reportedFootprint = footprint;
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "Could not publish split-activity footprint for tree {TreeId}", TreeId);
        }
    }

    /// <summary>
    /// Keeps an already-published footprint alive when a pass aborts before it
    /// can recompute the authoritative in-flight migration count.
    /// <para>
    /// Four suppressors end a pass early - auto-split disabled, the min-tree-age
    /// grace period, a resize/reshard/merge/snapshot in progress, and a pending
    /// bulk graft - but none of them stop migrations that are already draining,
    /// since those run on their own coordinators. Without this refresh the footprint
    /// would lapse after its time-to-live and the migration-activity source would
    /// report an idle cluster while migrations were genuinely in flight, which is the
    /// precise failure the scale-in gate exists to prevent. Re-reporting the last
    /// known count can only over-report for one pass if those migrations have since
    /// finished, which holds scale-in marginally longer - the safe direction -
    /// and self-corrects on the next unsuppressed pass.
    /// </para>
    /// <para>
    /// Costs nothing when no footprint is outstanding, so an idle tree is
    /// unaffected. Routed through whichever path originally published the
    /// footprint, so a capped tree's entry stays in the admission ledger.
    /// </para>
    /// </summary>
    private async Task RefreshOutstandingFootprintAsync(LatticeOptions options)
    {
        if (_reportedFootprint <= 0) return;

        if (options.MaxClusterConcurrentAutoSplits is { } clusterCap)
        {
            try
            {
                var gate = grainFactory.GetGrain<IClusterSplitConcurrencyGrain>(ClusterSplitConcurrencyKey);
                await gate.AcquireSlotsAsync(
                    TreeId, _reportedFootprint, desiredNew: 0, clusterCap, FootprintTtl(options));
            }
            catch (Exception ex)
            {
                logger.LogDebug(ex, "Could not refresh split footprint for tree {TreeId}", TreeId);
            }

            return;
        }

        await PublishFootprintAsync(_reportedFootprint, options);
    }

    /// <summary>
    /// Returns the monitor's first-ever activation time for this tree,
    /// loading and persisting the value on first use so it survives silo
    /// restarts. Without persistence, the
    /// <see cref="LatticeOptions.AutoSplitMinTreeAge"/> grace period would
    /// restart on every activation and a cluster with frequent restarts
    /// would never trigger autonomic splits.
    /// <para>
    /// The write is the monitor's own state write, so it defers under estate
    /// load shedding (epic #6907, item #6915) while the grain-state target
    /// sheds: the first observed time is used from memory meanwhile, and the
    /// write runs once it is admitted or overdue.
    /// </para>
    /// </summary>
    /// <param name="nowUtc">
    /// The "now" reference used by the caller so the persisted value is
    /// never newer than the caller's own clock read. On first use this
    /// becomes the stored activation time.
    /// </param>
    private async Task<DateTime> GetOrSetActivationUtcAsync(DateTime nowUtc)
    {
        if (state.State.ActivationUtc is DateTime v) return v;

        // While estate load shedding defers the write, the first observed time
        // stands in memory, so the grace period still runs from it; the write
        // is asked for again on every later call and runs once overdue.
        var activationUtc = _unpersistedActivationUtc ?? nowUtc;
        using var admission = _splitShedding.AdmitGrainStateWork(EstateWorkKind.HotShardSplit, _stateWriteDeferredSince);
        if (!admission.MayRun)
        {
            _stateWriteDeferredSince = admission.DeferredSince;
            _unpersistedActivationUtc = activationUtc;
            return activationUtc;
        }

        _stateWriteDeferredSince = null;
        var prev = state.State.ActivationUtc;
        state.State.ActivationUtc = activationUtc;
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            // Restore in-memory state so the idempotency guard above does
            // not short-circuit subsequent retries from this activation.
            state.State.ActivationUtc = prev;
            throw;
        }
        _unpersistedActivationUtc = null;
        return activationUtc;
    }

    /// <inheritdoc />
    public async Task EnsureRunningAsync()
    {
        // INVARIANT (load-bearing for [AlwaysInterleave] on the interface,
        // #2218): there must be no await between the `if (_running) return;`
        // guard and `_running = true;`. Single-threaded turn semantics then let
        // at most one caller run the body, and a call admitted mid-sampling-pass
        // observes `_running == true` here and returns without touching state.
        // NOTE the deliberate asymmetry with ShardHealingOrchestratorGrain: this
        // monitor sets `_running` BEFORE the AutoSplitEnabled check, so a
        // disabled monitor latches and never re-evaluates (preserving #2181's
        // semantics); the orchestrator checks its switch first and does not
        // latch. Both are no-ops under interleaving - do not align them.
        if (_running) return;

        // A copy its owner aliases stays stood down (issue #6097): until the
        // recheck latch lapses an arming call does nothing at all. Synchronous,
        // for the invariant above.
        var standingDown = state.State.AliasStandDownOwner is not null;
        if (standingDown && TimeProvider.GetUtcNow().UtcDateTime < _aliasStandDownRecheckAfterUtc) return;

        _running = true;

        var options = Options;
        if (!options.AutoSplitEnabled) return;

        // The sampling timer is armed BEFORE any await, and nothing below
        // disarms it (#3713, mirroring #3682). `_running` is latched above, so
        // if the timer came last a fault in the keepalive registration -
        // typically Orleans' reminder service still initializing, which waits
        // ~20s and then throws - or in the activation-time write would leave
        // this activation claiming to run with nothing sampling, and every later
        // call would return at the guard. The keepalive only re-activates the
        // monitor after collection; the timer is the work.
        if (_timer is null) StartTimer();

        // A stood-down alias target only re-checks: its next pass either stands
        // down again or clears the record, and only then is the keepalive
        // registered (see OnTimerTickAsync).
        if (standingDown) return;

        try
        {
            await RegisterKeepaliveAsync();
        }
        catch (Exception ex) when (ReminderServiceReadiness.IsStillInitializing(ex))
        {
            // Transient by Orleans' own contract. The timer is armed, so the
            // caller's request has been met; the next sampling tick retries the
            // registration (see OnTimerTickAsync).
            logger.LogDebug(
                "Deferred the hot-shard-monitor keepalive reminder for tree {TreeId}: reminder service still initializing; the next sampling tick retries it.",
                TreeId);
        }

        // Initialize the persisted activation time on first use. A fault here
        // still surfaces, but the timer is armed and the sampling pass
        // re-attempts the initialization on its next tick.
        await GetOrSetActivationUtcAsync(TimeProvider.GetUtcNow().UtcDateTime);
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
            logger.LogWarning(ex, "Failed to unregister hot-shard-monitor reminder for tree {TreeId}", TreeId);
        }

        this.DeactivateOnIdle();
    }

    /// <summary>
    /// How long an activation that stood down for an alias target answers arming
    /// calls without re-checking (issue #6097). The tree's routers are stateless
    /// workers whose every new activation arms this monitor, so without the
    /// latch each one would cost a sampling pass.
    /// </summary>
    internal static readonly TimeSpan AliasStandDownRecheckInterval = TimeSpan.FromMinutes(15);

    /// <summary>
    /// UTC instant before which an arming call on a stood-down alias target
    /// returns at once. <see cref="DateTime.MinValue"/> on a fresh activation, so
    /// its first arming call re-checks.
    /// </summary>
    private DateTime _aliasStandDownRecheckAfterUtc = DateTime.MinValue;

    /// <summary>
    /// Stands down for a tree its <paramref name="owner"/> aliases (issues #6083,
    /// #6097). Unlike <see cref="StopAsync"/> the stand-down is recorded durably
    /// and the activation is kept, so neither a later arming call on this
    /// activation nor a fresh activation re-registers the keepalive: each
    /// re-checks with one pass at most once per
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
                "Standing the hot-shard monitor for tree {TreeId} down: tree {Owner} routes through it, so its shards are split through that tree.",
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
                logger.LogWarning(ex, "Failed to record the alias stand-down of the hot-shard monitor for tree {TreeId}", TreeId);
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
            logger.LogWarning(ex, "Failed to unregister hot-shard-monitor reminder for tree {TreeId}", TreeId);
        }
    }

    /// <summary>
    /// Clears the alias stand-down once the tree is no longer an alias target,
    /// so the pass that observed it registers the keepalive again.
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
            "Tree {TreeId} is no longer routed through by tree {Owner}; its hot-shard monitor resumes.",
            TreeId, previous);
    }

    /// <summary>
    /// Stops this monitor when its tree's deletion record holds a completed
    /// purge, so no sample ever runs against a purged id (issue #4219). A tree
    /// that is merely not created yet keeps its monitor armed.
    /// </summary>
    private async Task StopIfPurgedAsync()
    {
        if (await grainFactory.GetGrain<ITreeDeletionGrain>(TreeId).HoldsCompletedPurgeAsync())
            await StopAsync();
    }

    /// <inheritdoc />
    public async Task ReceiveReminder(string reminderName, TickStatus status)
    {
        if (reminderName != KeepaliveReminderName) return;
        if (!Options.AutoSplitEnabled) return;

        // Defensively re-register the keepalive if the current period drifts
        // from the configured value. Protects against stale-period reminders
        // that survived option changes or Orleans upgrades.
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
        var period = Options.HotShardSampleInterval;
        if (period <= TimeSpan.Zero) period = LatticeOptions.DefaultHotShardSampleInterval;
        _timer = this.RegisterGrainTimer(
            OnTimerTickAsync,
            new GrainTimerCreationOptions(dueTime: period, period: period));
    }

    private async Task OnTimerTickAsync(CancellationToken ct)
    {
        try
        {
            await RunSamplingPassAsync();
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Hot-shard sampling pass failed for tree {TreeId}", TreeId);
        }

        // After the pass, not before it: a registration inside the reminder
        // service's startup window can wait ~20s, and sampling must not. A pass
        // that stopped the monitor, or found the tree still an alias target,
        // must not leave a keepalive behind (issue #6097).
        if (_keepaliveRegistered || !_running || state.State.AliasStandDownOwner is not null) return;
        try
        {
            await RegisterKeepaliveAsync();
        }
        catch (Exception ex) when (ReminderServiceReadiness.IsStillInitializing(ex))
        {
            logger.LogDebug(
                "Hot-shard-monitor keepalive reminder for tree {TreeId} still deferred: reminder service still initializing.",
                TreeId);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to register the hot-shard-monitor keepalive reminder for tree {TreeId}; the next sampling tick retries it.", TreeId);
        }
    }

    /// <inheritdoc />
    public async Task RunSamplingPassAsync()
    {
        // The split deferral stamp survives only into a pass that defers the
        // splits again; any other outcome of this pass means no split is owed
        // any more, so a stale stamp never jumps a later episode's queue.
        var splitDeferredSince = _splitDeferredSince;
        _splitDeferredSince = null;

        var options = Options;
        if (!options.AutoSplitEnabled)
        {
            await RefreshOutstandingFootprintAsync(options);
            return;
        }

        var nowUtc = TimeProvider.GetUtcNow().UtcDateTime;

        // Observe the tree before doing anything for it (issue #4219). The
        // resolve never registers, so a sample cannot recreate a tree, and a
        // purged tree stops this monitor instead of being sampled. A tree that
        // was never created is merely skipped: its first write still needs a
        // running monitor.
        var resolved = await optionsResolver.ResolveIfRegisteredAsync(TreeId);
        if (resolved is null)
        {
            await StopIfPurgedAsync();
            return;
        }

        // Use the persisted activation time, initializing it if first use.
        var activationUtc = await GetOrSetActivationUtcAsync(nowUtc);

        // Enforce the min-age grace period before allowing splits to trigger.
        if (nowUtc - activationUtc < options.AutoSplitMinTreeAge)
        {
            await RefreshOutstandingFootprintAsync(options);
            return;
        }

        // Suppress while bulk maintenance is in flight.
        //
        // The coordinators are probed directly rather than through the four
        // ILattice status verbs, which only forward to them after a gate check
        // this in-silo pass would bypass anyway - see TreeMaintenanceProbe. The
        // system-origin scope is kept so that, should a coordinator ever gate its
        // status read, this timer-driven pass (which runs with no caller identity)
        // is not silently denied and auto-split silently disabled by the
        // catch-and-warn handler in OnTimerTickAsync. AccessGateSystemOrigin is a
        // reserved capability key that LatticeCapabilityStrippingCallFilter strips
        // from any genuine external Orleans client, so it cannot be forged inbound
        // and only ever marks in-silo library machinery such as this monitor.
        using (LatticeAccessGateContext.EnterSystemOrigin())
        {
            if (await TreeMaintenanceProbe.IsMaintenanceInFlightAsync(grainFactory, TreeId))
            {
                await RefreshOutstandingFootprintAsync(options);
                return;
            }
        }

        // Resolve the current shard map and list of physical shards. The read
        // goes through the silo's bounded registry path rather than straight at
        // the registry singleton: this monitor is birthed once per tree, so an
        // un-gated read here is one of the two terms in the cold-start fan-in
        // product that RegistryFanInGate exists to bound. The physical id and
        // the map are both projections of the same registry row, so one entry
        // read yields both instead of a resolve followed by a map read.
        var entry = await optionsResolver.RegistryReads.GetEntryAsync(TreeId);

        // A copy another tree aliases is split through that tree, whose row holds
        // the routing map. A monitor keyed by the copy itself - armed when a
        // restore or resize activated the copy's own router - would commit its
        // splits onto the copy's row, which nothing routes by (issue #6083). It
        // stands down durably, so the copy's next router activation does not
        // re-arm it (issue #6097).
        if (await ShardMapCommitFence.IsAliasTargetAsync(grainFactory.GetLatticeRegistry(), entry, TreeId))
        {
            await StandDownForAliasOwnerAsync(entry!.DerivedFrom!);
            return;
        }

        if (state.State.AliasStandDownOwner is not null)
            await ClearAliasStandDownAsync();

        var physicalTreeId = entry?.PhysicalTreeId ?? TreeId;
        var map = entry?.ShardMap
            ?? ShardMap.GetOrCreateDefaultShared(LatticeConstants.DefaultVirtualShardCount, resolved.ShardCount);
        var physicalShards = map.GetPhysicalShardIndices();

        // Prune cooldown entries for shards no longer present in the current
        // map. Without this, the dictionary grows unbounded over the monitor's
        // lifetime as shards are retired by resizes or merges (audit bug #12).
        if (_shardCooldownUntilUtc.Count > 0)
        {
            List<int>? stale = null;
            foreach (var key in _shardCooldownUntilUtc.Keys)
            {
                if (!physicalShards.Contains(key))
                    (stale ??= []).Add(key);
            }
            if (stale is not null)
            {
                foreach (var key in stale)
                    _shardCooldownUntilUtc.Remove(key);
            }
        }

        // Poll hotness in parallel, plus pending-bulk + splitting status. The
        // resolved shard-grain references are kept for the pass so the
        // occupancy phase below reuses them instead of re-formatting a grain
        // key per candidate.
        var shardCount = physicalShards.Count;
        var shards = ArrayPool<IShardRootGrain>.Shared.Rent(shardCount);
        var statusTasks = new Task<ShardSamplingStatus>[shardCount];
        EstateAdmission splitAdmission = default;
        try
        {
            // One sampling call per shard returns hotness, pending-bulk, and
            // splitting status together (three calls per shard before).
            for (int i = 0; i < shardCount; i++)
            {
                var shard = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{physicalShards[i]}");
                shards[i] = shard;
                statusTasks[i] = shard.GetSamplingStatusAsync();
            }
            await Task.WhenAll(statusTasks);

            // Count shard migrations already in flight from the splitting-status
            // results. A shard reports IsSplitting==true while it is the
            // source of an unfinished split or the donor of a consolidation
            // fold; this is our authoritative cluster-wide concurrency
            // counter, surviving silo restarts and monitor reactivation.
            var inFlight = 0;
            for (int i = 0; i < shardCount; i++)
            {
                if (!statusTasks[i].Result.IsSplitting) continue;
                inFlight++;
                ShardMigrationResizeInterlock.EnsureMigrationDriven(grainFactory, TreeId, physicalShards[i]);
            }

            // Emit the per-tree in-flight migration count every pass, regardless of
            // whether the cluster gate is enabled, so operators can compute the
            // cluster aggregate as a sum across the tree tag and decide whether they
            // need MaxClusterConcurrentAutoSplits at all.
            var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(TreeId));
            var tenantTag = LatticeTenantLabel.ForTree(TreeId);
            LatticeMetrics.SplitInFlight.Record(inFlight, treeTag, tenantTag);

            // Suppress all autonomic splits if any shard has a pending bulk graft.
            // (Bulk grafts mutate tree topology in ways the split coordinator
            // cannot interleave with safely.) Splits already draining are unaffected
            // by the graft, so publish the authoritative count we just measured
            // before bailing out rather than letting the footprint lapse.
            for (int i = 0; i < shardCount; i++)
            {
                if (!statusTasks[i].Result.HasPendingBulkOperation) continue;

                if (options.MaxClusterConcurrentAutoSplits is null && (inFlight > 0 || _reportedFootprint > 0))
                    await PublishFootprintAsync(inFlight, options);
                else
                    await RefreshOutstandingFootprintAsync(options);

                return;
            }

            var maxConcurrent = options.MaxConcurrentAutoSplits;
            if (maxConcurrent < 1) maxConcurrent = 1;
            var slotsAvailable = inFlight >= maxConcurrent ? 0 : maxConcurrent - inFlight;

            // Build the candidate list of hot, eligible shards. Eligibility is
            // decided by the pure ShardSplitAdmissionCore so the exact production
            // rule is unit-testable without a silo. Rate alone cannot tell a hot
            // shard from a hot tree, so the pass also measures the SHAPE of the
            // load: a bulk ingest drives every shard far above the ops/sec
            // threshold at once, and splitting it relieves nothing while
            // permanently multiplying grain activations.
            var policy = ShardSplitAdmissionPolicy.FromOptions(options);
            var threshold = options.HotShardOpsPerSecondThreshold;
            var candidates = new List<(double Rate, int Position)>(shardCount);
            var deferredUniformLoad = 0;
            var deferredLowOccupancy = 0;
            var deferredShardCeiling = 0;

            // Two contiguous halves of one rented buffer: the per-shard rates in
            // shard order, and a scratch copy the median sort may reorder.
            var rateBuffer = ArrayPool<double>.Shared.Rent(shardCount * 2);
            try
            {
                var rates = rateBuffer.AsSpan(0, shardCount);
                var scratch = rateBuffer.AsSpan(shardCount, shardCount);
                var maxRate = 0d;
                for (int i = 0; i < shardCount; i++)
                {
                    var h = statusTasks[i].Result.Hotness;
                    var rate = ShardSplitAdmissionCore.ComputeRate(h.Reads, h.Writes, h.Window);
                    rates[i] = rate;
                    if (rate > maxRate) maxRate = rate;
                }
                rates.CopyTo(scratch);
                var skewRatio = ShardSplitAdmissionCore.ComputeSkewRatio(
                    maxRate, ShardSplitAdmissionCore.ComputeMedianRate(scratch));

                if (slotsAvailable > 0)
                {
                    for (int i = 0; i < shardCount; i++)
                    {
                        var sample = new ShardSplitSample
                        {
                            Rate = rates[i],
                            Entries = ShardSplitSample.EntriesNotSampled,
                            OwnedSlots = CountOwnedSlots(map, physicalShards[i]),
                            IsSplitting = statusTasks[i].Result.IsSplitting,
                            InCooldown = _shardCooldownUntilUtc.TryGetValue(physicalShards[i], out var until)
                                && nowUtc < until,
                        };

                        switch (ShardSplitAdmissionCore.Evaluate(in sample, in policy, skewRatio, shardCount))
                        {
                            case ShardSplitAdmissionOutcome.Admitted:
                                candidates.Add((rates[i], i));
                                break;
                            case ShardSplitAdmissionOutcome.UniformLoad:
                                deferredUniformLoad++;
                                break;
                            case ShardSplitAdmissionOutcome.ShardCeilingReached:
                                deferredShardCeiling++;
                                break;
                            default:
                                break;
                        }
                    }

                    // Pick the top N hottest by rate (descending).
                    candidates.Sort(static (a, b) => b.Rate.CompareTo(a.Rate));
                }
            }
            finally
            {
                ArrayPool<double>.Shared.Return(rateBuffer);
            }

            // Estate load shedding (epic #6907, item #6915): while a storage
            // target the tree's maintenance touches is shedding, no new split is
            // admitted - and the occupancy probes, which walk leaf chains, are
            // not paid for either. The deferral is checked only once there is a
            // candidate, so a pass with nothing to split leaves no stamp. Splits
            // already draining run on their own coordinators, and the footprint
            // below is still published from the measured in-flight count.
            if (candidates.Count > 0)
            {
                splitAdmission = await _splitShedding.AdmitTreeWorkAsync(
                    EstateWorkKind.HotShardSplit, physicalTreeId, optionsResolver, splitDeferredSince);
                if (!splitAdmission.MayRun)
                {
                    _splitDeferredSince = splitAdmission.DeferredSince;
                    candidates.Clear();
                }
            }

            // Occupancy phase. Sampling a shard's live-entry count costs a leaf
            // chain walk, so it runs only for shards that already cleared every
            // cheaper clause - which is none at all under the uniform-load shape
            // this gate exists to refuse.
            if (candidates.Count > 0 && policy.MinShardEntries > 0)
            {
                deferredLowOccupancy += await ApplyOccupancyFloorAsync(candidates, shards, policy);
            }

            // How many splits this tree would start under its own per-tree cap.
            var desiredNew = Math.Min(slotsAvailable, candidates.Count);

            // Cluster-wide admission gate. When a ceiling is configured, report this
            // tree's authoritative in-flight migration count every pass - even when it wants no
            // new splits - so other trees see this tree's drain footprint, and
            // receive a grant of new slots against the remaining cluster headroom.
            //
            // With no ceiling configured the gate makes no admission decision, but it
            // is still the cluster's readable migration-activity source (surfaced by
            // ILatticeAdmin.GetSplitActivityAsync and consumed by the scaling
            // package's scale-in safety gate), so the footprint is published anyway.
            // That publication is edge-triggered - only while migrations are actually in
            // flight, plus one final call to clear a footprint we previously reported
            // - so an idle tree issues no extra RPC at all and the disabled path
            // behaves exactly as before in steady state.
            int triggerCount;
            var clusterDeferred = 0;
            if (options.MaxClusterConcurrentAutoSplits is { } clusterCap)
            {
                var gate = grainFactory.GetGrain<IClusterSplitConcurrencyGrain>(ClusterSplitConcurrencyKey);
                var granted = await gate.AcquireSlotsAsync(
                    TreeId, inFlight, desiredNew, clusterCap, FootprintTtl(options));
                triggerCount = granted;
                clusterDeferred = desiredNew - granted;
                _reportedFootprint = inFlight + granted;
            }
            else
            {
                triggerCount = desiredNew;

                // Report the post-trigger count, so splits started by this very pass
                // are visible to the safety gate immediately rather than one sampling
                // interval later. Over-reporting (a trigger that the coordinator
                // rejects as busy) is the conservative direction - it holds scale-in
                // slightly longer - and self-corrects on the next pass.
                var footprint = inFlight + triggerCount;
                if (footprint > 0 || _reportedFootprint > 0)
                    await PublishFootprintAsync(footprint, options);
            }

            // Candidates the tree could not start this pass: those beyond its own
            // per-tree cap plus any held back by the cluster gate.
            var suppressed = (candidates.Count - desiredNew) + clusterDeferred;
            if (suppressed > 0)
                LatticeMetrics.SplitCandidatesSuppressed.Add(suppressed, treeTag, tenantTag);
            if (clusterDeferred > 0)
                LatticeMetrics.SplitAdmissionDeferred.Add(clusterDeferred, treeTag, LatticeMetrics.SplitDeferredClusterCapReasonTag, tenantTag);
            if (deferredUniformLoad > 0)
                LatticeMetrics.SplitAdmissionDeferred.Add(deferredUniformLoad, treeTag, LatticeMetrics.SplitDeferredUniformLoadReasonTag, tenantTag);
            if (deferredLowOccupancy > 0)
                LatticeMetrics.SplitAdmissionDeferred.Add(deferredLowOccupancy, treeTag, LatticeMetrics.SplitDeferredLowOccupancyReasonTag, tenantTag);
            if (deferredShardCeiling > 0)
                LatticeMetrics.SplitAdmissionDeferred.Add(deferredShardCeiling, treeTag, LatticeMetrics.SplitDeferredShardCeilingReasonTag, tenantTag);

            if (triggerCount == 0) return;

            // Trigger each split via its own per-shard coordinator key. Each
            // coordinator runs independently and persists its own state, so
            // multiple splits proceed in parallel without coordination on this
            // monitor grain.
            // Saturate rather than overflow: a "never re-split" cooldown such as
            // TimeSpan.MaxValue would otherwise throw on every pass and wedge
            // auto-split for the whole tree.
            var cooldownUntilUtc = options.HotShardSplitCooldown >= DateTime.MaxValue - nowUtc
                ? DateTime.MaxValue
                : nowUtc + options.HotShardSplitCooldown;
            var triggers = new List<Task>(triggerCount);
            for (int i = 0; i < triggerCount; i++)
                triggers.Add(TriggerSplitAsync(
                    physicalShards[candidates[i].Position], candidates[i].Rate, threshold,
                    cooldownUntilUtc));

            await Task.WhenAll(triggers);
        }
        finally
        {
            splitAdmission.Dispose();

            // Only the first shardCount slots were populated; the rental is
            // rounded up to the next pool bucket, so clearArray: true would
            // wipe slack this method never touched.
            shards.AsSpan(0, shardCount).Clear();
            ArrayPool<IShardRootGrain>.Shared.Return(shards);
        }
    }

    /// <summary>
    /// Counts how many virtual slots a physical shard owns, stopping at two:
    /// the admission clause only asks whether there is more than one slot to
    /// subdivide, so the full count is never needed.
    /// </summary>
    private static int CountOwnedSlots(ShardMap map, int physicalShardIndex)
    {
        var owned = 0;
        foreach (var slot in map.Slots)
        {
            if (slot != physicalShardIndex) continue;
            owned++;
            if (owned > 1) break;
        }
        return owned;
    }

    /// <summary>
    /// Probes live-entry occupancy for each candidate and drops the ones holding
    /// too little data for a split to redistribute. Splitting a shard of a few
    /// dozen records relieves nothing and permanently doubles its activation
    /// footprint, which is exactly how a bulk ingest shatters a tree.
    /// <para>
    /// The probe is deliberately the last clause applied: it is the only input
    /// that costs an RPC, so it is paid for only by shards that already cleared
    /// the rate, skew, cooldown, ceiling, and slot-ownership clauses. The system
    /// origin scope mirrors the bulk-maintenance polls above - this timer-driven
    /// pass carries no caller identity, so a deny-by-default tree would
    /// otherwise fail closed and silently disable auto-split.
    /// </para>
    /// </summary>
    /// <returns>The number of candidates refused on occupancy grounds.</returns>
    private static async Task<int> ApplyOccupancyFloorAsync(
        List<(double Rate, int Position)> candidates,
        IShardRootGrain[] shards,
        ShardSplitAdmissionPolicy policy)
    {
        var probed = candidates.Count;
        var countTasks = ArrayPool<Task<int>>.Shared.Rent(probed);
        // Hoisted above the try so the finally can clear exactly the prefix
        // that was written: a dispatch failure breaks out early, so the
        // written count is not always `probed`.
        var dispatched = 0;
        try
        {
            ExceptionDispatchInfo? failure = null;
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                for (int i = 0; i < probed; i++)
                {
                    try
                    {
                        countTasks[i] = shards[candidates[i].Position].CountAsync();
                        dispatched++;
                    }
                    catch (Exception ex)
                    {
                        // A synchronous dispatch failure stops further probes,
                        // but the ones already in flight below still get awaited.
                        failure ??= ExceptionDispatchInfo.Capture(ex);
                        break;
                    }
                }

                // Await every dispatched probe even after one faults, so a
                // sibling's exception is never left unobserved, then surface the
                // first failure with its original stack.
                for (int i = 0; i < dispatched; i++)
                {
                    try
                    {
                        await countTasks[i];
                    }
                    catch (Exception ex)
                    {
                        failure ??= ExceptionDispatchInfo.Capture(ex);
                    }
                }
            }
            failure?.Throw();

            var kept = 0;
            for (int i = 0; i < probed; i++)
            {
                var sample = new ShardSplitSample
                {
                    Rate = candidates[i].Rate,
                    Entries = countTasks[i].Result,
                    OwnedSlots = 2,
                    IsSplitting = false,
                    InCooldown = false,
                };
                // Every other clause already passed for this candidate, so the
                // only outcome the core can return here is Admitted or
                // LowOccupancy. Routing through it keeps the floor's semantics
                // in one place instead of duplicating the comparison.
                if (ShardSplitAdmissionCore.Evaluate(in sample, in policy, double.PositiveInfinity, 0)
                    == ShardSplitAdmissionOutcome.Admitted)
                {
                    candidates[kept++] = candidates[i];
                }
            }

            var refused = probed - kept;
            candidates.RemoveRange(kept, refused);
            return refused;
        }
        finally
        {
            // Only the dispatched prefix holds Task references; clearArray:
            // true would additionally wipe the whole rounded-up rental.
            countTasks.AsSpan(0, dispatched).Clear();
            ArrayPool<Task<int>>.Shared.Return(countTasks);
        }
    }

    private async Task TriggerSplitAsync(int shardIndex, double rate, int threshold, DateTime cooldownUntilUtc)
    {
        var splitGrain = grainFactory.GetGrain<ITreeShardSplitGrain>($"{TreeId}/{shardIndex}");
        try
        {
            await splitGrain.SplitAsync(shardIndex);
            _shardCooldownUntilUtc[shardIndex] = cooldownUntilUtc;
            logger.LogInformation(
                "Triggered autonomic split of shard {ShardIndex} for tree {TreeId} (rate={Rate:F1} ops/s, threshold={Threshold})",
                shardIndex, TreeId, rate, threshold);
        }
        catch (InvalidOperationException ex) when (ex is not ILatticeDomainFault)
        {
            // Coordinator already busy on a different parameter set - ignore until next tick.
            logger.LogDebug(ex, "Could not trigger split for shard {ShardIndex} of tree {TreeId}", shardIndex, TreeId);
        }
    }
}
