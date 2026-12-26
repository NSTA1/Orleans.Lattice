using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Timers;
using System.Diagnostics;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Singleton-per-tree grain that owns a single reminder for tombstone compaction.
/// When the reminder fires, a grain timer is started that processes at most one
/// leaf batch from one shard per tick - avoiding a long-running grain call that
/// could hit Orleans timeouts for large trees. Failed shards are retried once
/// before being skipped.
/// <para>
/// Compaction progress is persisted so that a silo restart mid-compaction can
/// resume where it left off. A one-minute keepalive reminder is registered at the
/// start of compaction and unregistered on completion; if the silo restarts, the
/// keepalive fires and resumes the in-flight pass.
/// </para>
/// <para>
/// Under estate load shedding (epic #6907, item #6915) a tick of a reminder-,
/// ratio- or size-triggered pass, and the empty-leaf reclaim after a completed
/// shard, wait while a storage target the tree's maintenance touches is
/// shedding, and run once overdue. An operator pass is never deferred.
/// </para>
/// Key format: <c>{treeId}</c>.
/// </summary>
internal sealed class TombstoneCompactionGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    LatticeOptionsResolver optionsResolver,
    ILogger<TombstoneCompactionGrain> logger,
    [PersistentState("tombstone-compaction", LatticeOptions.StorageProviderName)]
    IPersistentState<TombstoneCompactionState> state) : ITombstoneCompactionGrain, IRemindable, IGrainBase
{
    private const string ReminderName = "tombstone-compaction";
    private const string KeepaliveReminderName = "compaction-keepalive";
    private const int MaxRetriesPerShard = 1;

    /// <summary>
    /// Every so many passes a shard is walked in full, although leaves are marked: nothing marks a leaf whose rows
    /// have expired, or got a delete from another region (issue #7144). Each pass walks other shards.
    /// </summary>
    internal const int PassesPerFullWalk = 8;

    /// <summary>Trigger label written to pass-level telemetry.</summary>
    internal const string TriggerReminder = "reminder";
    internal const string TriggerRatio = "ratio";
    internal const string TriggerSize = "size";
    internal const string TriggerOperator = "operator";

    private string TreeId => context.GrainId.Key.ToString()!;
    private LatticeOptions Options => optionsMonitor.Get(TreeId);
    IGrainContext IGrainBase.GrainContext => context;

    private IGrainTimer? _compactionTimer;
    private readonly PublishEventsGate _eventsGate = new();

    /// <summary>
    /// This activation's access to estate load shedding (epic #6907, item
    /// #6915): a timer tick of a reminder-, ratio- or size-triggered pass, and
    /// the empty-leaf reclaim that follows a completed shard, defer while a
    /// storage target the tree's maintenance touches is shedding. An operator
    /// pass never defers.
    /// </summary>
    private readonly EstateMaintenanceShedding _compactionShedding = new(context);

    /// <summary>When the pass's next tick was first deferred, or <see langword="null"/>. Activation memory only.</summary>
    private DateTimeOffset? _tickDeferredSince;

    /// <summary>
    /// The empty-leaf reclaim a completed shard still owes because shedding
    /// deferred it, or <see langword="null"/>. While one is owed the pass stays
    /// open and each tick asks for it before any further compaction.
    /// </summary>
    private OwedReclaim? _owedReclaim;

    /// <summary>When <see cref="_owedReclaim"/> was first deferred, or <see langword="null"/>.</summary>
    private DateTimeOffset? _reclaimDeferredSince;

    /// <summary>The tick deferral stamp. Test seam.</summary>
    internal DateTimeOffset? TickDeferredSinceForTests => _tickDeferredSince;

    /// <summary>The shard whose empty-leaf reclaim is owed, or <see langword="null"/>. Test seam.</summary>
    internal int? OwedReclaimShardForTests => _owedReclaim?.ShardIndex;

    /// <summary>A shard's empty-leaf reclaim that shedding deferred.</summary>
    /// <param name="PhysicalTreeId">The physical tree the shard belongs to.</param>
    /// <param name="ShardIndex">The physical shard index.</param>
    private readonly record struct OwedReclaim(string PhysicalTreeId, int ShardIndex);

    /// <summary>
    /// Trigger label of the in-flight pass; written by
    /// <see cref="StartCompactionAsync"/> / <see cref="RunCompactionPassAsync"/>
    /// and consumed by <see cref="CompleteCompactionAsync"/> /
    /// <see cref="ProcessNextShardAsync"/> to tag pass-level telemetry.
    /// Defaults to <see cref="TriggerReminder"/>.
    /// </summary>
    private string _currentTriggerKind = TriggerReminder;

    /// <summary>Wall-clock start of the in-flight pass, set on transition into <c>InProgress</c>.</summary>
    private long _passStartTimestamp;

    /// <summary>
    /// Optional shard-scope filter for the in-flight pass. When non-null,
    /// <see cref="ProcessNextShardAsync"/> compacts only the listed
    /// physical shard indices instead of the full topology. Used by
    /// <see cref="RequestCompactionAsync"/> to scope an out-of-cycle pass.
    /// </summary>
    private int[]? _scopedShardIndices;

    /// <summary>
    /// Snapshot of the resolved <see cref="LatticeOptions.CompactionShardTickInterval"/>
    /// for the in-flight pass. Set when the pass transitions into
    /// <c>InProgress</c> (via <see cref="BeginCompactionStateAsync"/> or
    /// <see cref="BeginScopedCompactionStateAsync"/>) and read once when
    /// the grain timer is registered. Mid-pass option changes do not
    /// retroactively reshape the in-flight pass; the next pass picks up
    /// the new value. Falls back to
    /// <see cref="LatticeOptions.DefaultCompactionShardTickInterval"/> if
    /// the snapshot has not been set (defence-in-depth for callers that
    /// register the timer without going through the begin helpers - none
    /// exist in this repository today, but the fallback prevents a
    /// zero-period timer if someone adds one later).
    /// </summary>
    private TimeSpan _currentTickInterval = LatticeOptions.DefaultCompactionShardTickInterval;

    /// <summary>
    /// Snapshot of the resolved <see cref="LatticeOptions.CompactionLeafBatchSize"/>
    /// for the in-flight pass. Set when the pass transitions into
    /// <c>InProgress</c> alongside <see cref="_currentTickInterval"/>;
    /// caps the number of leaves visited per shard timer tick. Mid-pass
    /// option changes do not retroactively reshape the in-flight pass.
    /// Falls back to <see cref="LatticeOptions.DefaultCompactionLeafBatchSize"/>
    /// if the snapshot has not been set.
    /// </summary>
    private int _currentLeafBatchSize = LatticeOptions.DefaultCompactionLeafBatchSize;

    /// <summary>
    /// Test-only seam exposing the snapshot of
    /// <see cref="LatticeOptions.CompactionLeafBatchSize"/> captured
    /// when the in-flight pass began.
    /// </summary>
    internal int CurrentLeafBatchSizeForTests => _currentLeafBatchSize;

    /// <summary>
    /// Everything a leaf batch may mutate about its position within the current
    /// shard, as one value. The chain walk resumes from a <b>key</b>, the
    /// dirty-leaves fast path from an <b>index</b> into its persisted snapshot,
    /// and the snapshot itself is pulled by the batch that enters a shard and
    /// dropped by whichever path leaves it - but
    /// every caller that guards a state write has to save and restore all of it
    /// as a unit, or a failing persist leaves the activation's position ahead of
    /// disk (issue 1973). The superseded leaf-id cursor is carried too, so
    /// discarding it is itself revertible.
    /// </summary>
    private readonly record struct ShardLeafCursor(
        string? Key,
        int DirtyIndex,
        string? LegacyLeafId,
        string[]? DirtyLeaves,
        HybridLogicalClock DirtyAdvance);

    /// <summary>Captures the current in-shard position.</summary>
    private ShardLeafCursor CaptureShardCursor()
        => new(state.State.NextLeafKeyInShard,
               state.State.CurrentShardDirtyIndex,
               state.State.NextLeafIdInShard,
               state.State.CurrentShardDirtyLeaves,
               state.State.CurrentShardDirtyAdvance);

    /// <summary>Restores a previously captured in-shard position.</summary>
    private void RestoreShardCursor(ShardLeafCursor cursor)
    {
        state.State.NextLeafKeyInShard = cursor.Key;
        state.State.CurrentShardDirtyIndex = cursor.DirtyIndex;
        state.State.NextLeafIdInShard = cursor.LegacyLeafId;
        state.State.CurrentShardDirtyLeaves = cursor.DirtyLeaves;
        state.State.CurrentShardDirtyAdvance = cursor.DirtyAdvance;
    }

    /// <summary>
    /// Resets the in-shard resume position, so the next batch starts at the
    /// beginning of whatever shard it enters. Also clears the superseded
    /// leaf-id cursor, so state written by an older build cannot survive into a
    /// pass that no longer reads it.
    /// </summary>
    /// <remarks>
    /// The dirty-leaves snapshot is part of the position, not a cache beside
    /// it: the list names leaves ONE shard root nominated, and the watermark is
    /// only meaningful against that same shard's dirty set. Leaving either in
    /// place makes the next shard's first batch find a non-null list, skip its
    /// own <c>GetDirtyLeavesSinceLastCompactionAsync</c> entirely, walk leaves
    /// it was never handed, and then drain its dirty set up to a watermark it
    /// never observed - discarding dirty-leaf signal for leaves that were never
    /// compacted. The completion path clears it explicitly, so the gap was only
    /// ever on the paths that LEAVE a shard without finishing it: the
    /// retries-exhausted skip, a scoped or operator pass re-entering at a
    /// different shard, and pass completion.
    /// </remarks>
    private void ClearShardCursor()
    {
        state.State.NextLeafKeyInShard = null;
        state.State.CurrentShardDirtyIndex = 0;
        state.State.NextLeafIdInShard = null;
        state.State.CurrentShardDirtyLeaves = null;
        state.State.CurrentShardDirtyAdvance = default;
    }

    /// <summary>
    /// Test-only seam exposing the snapshot of
    /// <see cref="LatticeOptions.CompactionShardTickInterval"/> captured
    /// when the in-flight pass began. Returns the
    /// <see cref="LatticeOptions.DefaultCompactionShardTickInterval"/>
    /// fallback if no pass has been begun on this activation.
    /// </summary>
    internal TimeSpan CurrentTickIntervalForTests => _currentTickInterval;

    private bool IsCompactionDisabled => Options.TombstoneGracePeriod == Timeout.InfiniteTimeSpan;

    private IHostApplicationLifetime? _lifetime;
    private bool _lifetimeResolved;

    /// <summary>
    /// Resolves the optional <see cref="IHostApplicationLifetime"/> from the
    /// activation's service provider. Cached after first lookup; returns
    /// <see langword="null"/> on non-hosted test activations. Mirrors the
    /// lazy-resolve pattern the atomic-write saga coordinator established.
    /// </summary>
    private IHostApplicationLifetime? ResolveLifetime()
    {
        if (_lifetimeResolved) return _lifetime;
        _lifetimeResolved = true;
        _lifetime = context.ActivationServices?.GetService<IHostApplicationLifetime>();
        return _lifetime;
    }

    /// <summary>
    /// Fast-fails an operator-driven compaction pass with
    /// <see cref="LatticeShuttingDownException"/> when the host has begun
    /// shutting down, before the pass issues any leaf compaction writes. A
    /// no-op on a healthy host or a non-hosted test activation. The reminder-
    /// and timer-driven passes are not guarded here: they have no external
    /// caller to surface the typed exception to and are resumed from their
    /// persisted cursor by the keepalive reminder on the next activation.
    /// </summary>
    private void ThrowIfShuttingDown()
    {
        if (ResolveLifetime() is { } lifetime && lifetime.ApplicationStopping.IsCancellationRequested)
            throw new LatticeShuttingDownException(
                $"Tombstone compaction of tree '{TreeId}' refused: the silo is shutting down (ApplicationStopping is signalled); "
                + "the write was not dispatched to the write-ahead-log writer.");
    }


    public async Task EnsureReminderAsync()
    {
        if (IsCompactionDisabled) return;

        // Register only when absent (issue #3592). RegisterOrUpdateReminder
        // restarts the schedule at now + dueTime, and every new LatticeGrain
        // worker calls this on its first write, so an unconditional call moved
        // the next pass a full period out each time, and a tree that kept getting
        // new workers never compacted. A changed TombstoneGracePeriod is still
        // applied: ReceiveReminder re-registers when a tick's period differs.
        if (await reminderRegistry.GetReminder(context.GrainId, ReminderName) is not null) return;

        var period = ClampPeriod(Options.TombstoneGracePeriod);
        await reminderRegistry.RegisterOrUpdateReminder(
            callingGrainId: context.GrainId,
            reminderName: ReminderName,
            dueTime: period,
            period: period);
    }

    public async Task RunCompactionPassAsync()
    {
        if (IsCompactionDisabled) return;
        ThrowIfShuttingDown();

        _currentTriggerKind = TriggerOperator;
        _passStartTimestamp = Stopwatch.GetTimestamp();
        // Snapshot the leaf batch size for this operator-driven pass so
        // the per-shard loop below honours the same cap as the
        // reminder-driven pass.
        _currentLeafBatchSize = optionsResolver.GetCompactionSchedule(TreeId).LeafBatchSize;
        try
        {
            var (physicalTreeId, physicalShards) = await ResolveShardTopologyAsync();
            CountPass();
            foreach (var shardIndex in physicalShards)
            {
                // Operator-driven full pass: drive CompactShardBatchAsync
                // until it reports the shard is done. The in-shard cursor
                // lives on state.State.NextLeafKeyInShard (chain walk) /
                // CurrentShardDirtyIndex (dirty-set fast path) and is reset
                // between shards so each shard starts from its leftmost
                // leaf. This path does not persist between batches; the
                // operator is willing to block on the full pass.
                ClearShardCursor();
                bool shardDone;
                do
                {
                    shardDone = await CompactShardBatchAsync(physicalTreeId, shardIndex, Options.TombstoneGracePeriod);
                }
                while (!shardDone);
            }
            // Clear the transient in-memory cursor on completion so the
            // next reminder-driven pass starts fresh.
            ClearShardCursor();
        }
        finally
        {
            RecordPassDuration(_currentTriggerKind);
        }
    }

    public async Task<bool> RequestCompactionAsync(int shardIndex, string triggerKind)
    {
        var honoured = await TryBeginRequestedCompactionAsync(shardIndex, triggerKind);
        if (!honoured) return false;

        // Bookkeeping accepted - now start the per-tick timer outside
        // the bookkeeping helper so unit tests can drive the
        // state-machine transition without the Orleans timer
        // infrastructure (which is unavailable in `Substitute.For<IGrainContext>()`).
        _compactionTimer = this.RegisterGrainTimer(
            OnCompactionTimerTick,
            new GrainTimerCreationOptions(dueTime: TimeSpan.Zero, period: _currentTickInterval));
        return true;
    }

    /// <summary>
    /// Validates the cooldown / topology guards, persists the trigger
    /// timestamp, and transitions the grain into a single-shard
    /// in-progress pass. Returns <c>true</c> when the request was
    /// honoured (the caller still needs to start the per-tick timer);
    /// <c>false</c> when the request was dropped. Exposed as
    /// <c>internal</c> for unit testing.
    /// </summary>
    internal async Task<bool> TryBeginRequestedCompactionAsync(int shardIndex, string triggerKind)
    {
        ArgumentNullException.ThrowIfNull(triggerKind);
        if (IsCompactionDisabled) return false;
        if (_compactionTimer is not null || state.State.InProgress) return false;
        if (triggerKind != TriggerRatio && triggerKind != TriggerSize && triggerKind != TriggerOperator)
        {
            throw new ArgumentException($"Unknown triggerKind '{triggerKind}'.", nameof(triggerKind));
        }

        // Cooldown gating - operator requests bypass.
        if (triggerKind != TriggerOperator)
        {
            var cooldown = Options.CompactionTriggerCooldown;
            if (cooldown > TimeSpan.Zero
                && state.State.LastTriggerAt is { } map
                && map.TryGetValue(shardIndex, out var lastAt)
                && DateTimeOffset.UtcNow - lastAt < cooldown)
            {
                return false;
            }
        }

        var (physicalTreeId, physicalShards) = await ResolveShardTopologyAsync();
        var found = false;
        for (var i = 0; i < physicalShards.Count; i++)
        {
            if (physicalShards[i] == shardIndex) { found = true; break; }
        }
        if (!found) return false;

        state.State.LastTriggerAt ??= [];
        state.State.LastTriggerAt[shardIndex] = DateTimeOffset.UtcNow;
        try
        {
            await state.WriteStateAsync();
        }
        catch (Exception ex)
        {
            // Best-effort: a failed bookkeeping write should not block
            // the requested compaction. Cooldown enforcement degrades
            // to "no record exists" on the next request, which means
            // back-to-back triggers may pass during the persist outage
            // - acceptable for an event-storm guard.
            logger.LogWarning(ex, "Failed to persist compaction trigger timestamp for tree {TreeId} shard {ShardIndex}", TreeId, shardIndex);
        }

        _currentTriggerKind = triggerKind;
        _scopedShardIndices = [shardIndex];
        try
        {
            await BeginScopedCompactionStateAsync(physicalTreeId, [shardIndex]);
        }
        catch
        {
            _scopedShardIndices = null;
            throw;
        }
        return true;
    }

    /// <summary>
    /// Persists the in-progress marker for a shard-scoped pass and
    /// registers the keepalive reminder, but does not start the grain
    /// timer. Exposed as <c>internal</c> so unit tests can drive the
    /// state-machine transition without the Orleans timer
    /// infrastructure.
    /// </summary>
    internal async Task BeginScopedCompactionStateAsync(string physicalTreeId, int[] shardIndices)
    {
        _passStartTimestamp = Stopwatch.GetTimestamp();
        // Snapshot the resolved tick interval at pass start; mid-pass
        // option changes do not retroactively reshape the in-flight pass.
        (_currentTickInterval, _currentLeafBatchSize) = optionsResolver.GetCompactionSchedule(TreeId);
        var prevInProgress = state.State.InProgress;
        var prevNextShardIndex = state.State.NextShardIndex;
        var prevShardRetries = state.State.ShardRetries;
        var prevPhysicalTreeId = state.State.PhysicalTreeId;
        var prevPhysicalShardIndices = state.State.PhysicalShardIndices;
        var prevShardCursorScoped = CaptureShardCursor();

        state.State.InProgress = true;
        state.State.NextShardIndex = 0;
        state.State.ShardRetries = 0;
        state.State.PhysicalTreeId = physicalTreeId;
        state.State.PhysicalShardIndices = shardIndices;
        // A scoped pass operates on a distinct shard list; any cursor
        // left over from a prior pass would apply to the wrong shard.
        ClearShardCursor();
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress;
            state.State.NextShardIndex = prevNextShardIndex;
            state.State.ShardRetries = prevShardRetries;
            state.State.PhysicalTreeId = prevPhysicalTreeId;
            state.State.PhysicalShardIndices = prevPhysicalShardIndices;
            RestoreShardCursor(prevShardCursorScoped);
            throw;
        }

        await reminderRegistry.RegisterOrUpdateReminder(
            callingGrainId: context.GrainId,
            reminderName: KeepaliveReminderName,
            dueTime: TimeSpan.FromMinutes(1),
            period: TimeSpan.FromMinutes(1));
    }

    private void RecordPassDuration(string triggerKind)
    {
        if (_passStartTimestamp == 0) return;
        var elapsedMs = (Stopwatch.GetTimestamp() - _passStartTimestamp) * 1000.0 / Stopwatch.Frequency;
        _passStartTimestamp = 0;
        var triggerTag = triggerKind switch
        {
            TriggerReminder => LatticeMetrics.TriggerReminderTag,
            TriggerRatio => LatticeMetrics.TriggerRatioTag,
            TriggerSize => LatticeMetrics.TriggerSizeTag,
            TriggerOperator => LatticeMetrics.TriggerOperatorTag,
            _ => new KeyValuePair<string, object?>(LatticeMetrics.TagTrigger, triggerKind),
        };
        LatticeMetrics.CompactionPassDuration.Record(elapsedMs,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(TreeId)),
            triggerTag,
            LatticeTenantLabel.ForTree(TreeId));
    }

    public async Task ReceiveReminder(string reminderName, TickStatus status)
    {
        if (IsCompactionDisabled) return;

        if (reminderName == ReminderName)
        {
            // Defensively re-register if the configured period drifts
            // from whatever Orleans is firing. Compare against the
            // TombstoneGracePeriod option each tick; if the effective period
            // differs, RegisterOrUpdateReminder replaces the schedule.
            var desired = ClampPeriod(Options.TombstoneGracePeriod);
            var actualPeriod = status.Period;
            if (actualPeriod != desired)
            {
                await reminderRegistry.RegisterOrUpdateReminder(
                    callingGrainId: context.GrainId,
                    reminderName: ReminderName,
                    dueTime: desired,
                    period: desired);
            }

            // Periodic compaction trigger - start a new pass if idle.
            if (_compactionTimer is not null) return;
            await StartCompactionAsync(startFromShard: 0);
        }
        else if (reminderName == KeepaliveReminderName)
        {
            // Keepalive fired - either resume a persisted in-flight pass or
            // clean up if compaction already finished.
            if (state.State.InProgress && _compactionTimer is null)
            {
                await StartCompactionAsync(startFromShard: state.State.NextShardIndex);
            }
            else if (!state.State.InProgress)
            {
                await UnregisterKeepaliveAsync();
            }
        }
    }

    /// <summary>
    /// Begins a compaction pass: persists in-progress state, registers the
    /// keepalive reminder, and starts the grain timer. Exposed as
    /// <c>internal</c> for unit testing (tests call
    /// <see cref="BeginCompactionStateAsync"/> + <see cref="ProcessNextShardAsync"/>
    /// directly to avoid the Orleans timer infrastructure).
    /// </summary>
    internal async Task StartCompactionAsync(int startFromShard)
    {
        // Reminder-driven entry point - tag pass-level telemetry as `reminder`.
        _currentTriggerKind = TriggerReminder;
        _passStartTimestamp = Stopwatch.GetTimestamp();
        await BeginCompactionStateAsync(startFromShard);

        // Fire immediately, then tick every CompactionShardTickInterval per shard.
        _compactionTimer = this.RegisterGrainTimer(
            OnCompactionTimerTick,
            new GrainTimerCreationOptions(dueTime: TimeSpan.Zero, period: _currentTickInterval));
    }

    /// <summary>
    /// Persists the in-progress marker and registers the keepalive reminder
    /// without starting the grain timer. Used by <see cref="StartCompactionAsync"/>
    /// and directly by unit tests.
    /// </summary>
    internal async Task BeginCompactionStateAsync(int startFromShard)
    {
        // Resolve the current shard topology (alias + physical shard list) and
        // persist it so the pass is resumable across silo restarts and immune
        // to mid-pass shard-map mutations (audit bug #1).
        var (physicalTreeId, physicalShards) = await ResolveShardTopologyAsync();

        // Snapshot the resolved tick interval at pass start; mid-pass
        // option changes do not retroactively reshape the in-flight pass.
        (_currentTickInterval, _currentLeafBatchSize) = optionsResolver.GetCompactionSchedule(TreeId);

        // Snapshot before mutating so a transient WriteStateAsync failure
        // does not leave the in-memory InProgress / shard cursor ahead of
        // disk. The keepalive ReceiveReminder branch reads
        // state.State.InProgress directly and would short-circuit against
        // a dirty value otherwise.
        var prevInProgress = state.State.InProgress;
        var prevNextShardIndex = state.State.NextShardIndex;
        var prevShardRetries = state.State.ShardRetries;
        var prevPhysicalTreeId = state.State.PhysicalTreeId;
        var prevPhysicalShardIndices = state.State.PhysicalShardIndices;
        var prevShardCursorBegin = CaptureShardCursor();
        var prevPasses = state.State.Passes;

        // Not for one that goes on after a restart. A pass over one shard that was cut short is not gone on with, this
        // one is new then.
        if (!state.State.InProgress || (state.State.PhysicalShardIndices is { Length: 1 } && physicalShards.Count > 1))
            CountPass();

        state.State.InProgress = true;
        state.State.NextShardIndex = startFromShard;
        state.State.ShardRetries = 0;
        state.State.PhysicalTreeId = physicalTreeId;
        state.State.PhysicalShardIndices = [.. physicalShards];
        // Preserve the in-shard cursor only when this is a resume into
        // the same shard the cursor refers to (the keepalive-fired
        // resume path). A pass that begins at a different shard - or
        // that begins at shard 0 with no in-flight state - must start
        // each shard's leaf walk from the leftmost leaf.
        if (startFromShard != prevNextShardIndex)
        {
            ClearShardCursor();
        }
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress;
            state.State.NextShardIndex = prevNextShardIndex;
            state.State.ShardRetries = prevShardRetries;
            state.State.PhysicalTreeId = prevPhysicalTreeId;
            state.State.PhysicalShardIndices = prevPhysicalShardIndices;
            state.State.Passes = prevPasses;
            RestoreShardCursor(prevShardCursorBegin);
            throw;
        }

        // Register a 1-minute keepalive so the grain is reactivated after a
        // silo restart. The minimum Orleans reminder period is 1 minute.
        await reminderRegistry.RegisterOrUpdateReminder(
            callingGrainId: context.GrainId,
            reminderName: KeepaliveReminderName,
            dueTime: TimeSpan.FromMinutes(1),
            period: TimeSpan.FromMinutes(1));
    }

    private void CountPass() => state.State.Passes = unchecked(state.State.Passes + 1);

    /// <summary>Whether this pass walks the shard in full. Not one that was started for the shard alone.</summary>
    private bool IsTurnOfFullWalk(int shardIndex) =>
        _scopedShardIndices is null && unchecked((uint)state.State.Passes + (uint)shardIndex) % PassesPerFullWalk == 0;

    private async Task OnCompactionTimerTick(CancellationToken ct)
    {
        await ProcessNextShardAsync();
    }

    /// <summary>
    /// Processes the next shard in the compaction pass. If all shards are done,
    /// completes the pass. Called by the grain timer tick; exposed as
    /// <c>internal</c> for unit testing without the Orleans timer infrastructure.
    /// <para>
    /// <b>Estate load shedding</b> (epic #6907, item #6915). Unless the pass is
    /// an operator's, the tick first asks the estate load gate for the storage
    /// targets the tree's maintenance touches - the grain-state target and the
    /// tree's WAL partitions - and does nothing while they shed: the pass keeps
    /// its place and the next tick asks again, carrying the deferral stamp, so
    /// the tick runs once it is overdue. A reclaim owed from a completed shard
    /// is asked for first, as its own item of work, and the pass neither moves
    /// to the next shard nor completes until it has run.
    /// </para>
    /// </summary>
    internal async Task ProcessNextShardAsync()
    {
        var gated = _currentTriggerKind != TriggerOperator;
        if (_owedReclaim is not null)
        {
            await RunOwedReclaimAsync(gated);
            return;
        }

        EstateAdmission tick = default;
        if (gated)
        {
            tick = await _compactionShedding.AdmitTreeWorkAsync(
                EstateWorkKind.TombstoneCompaction, state.State.PhysicalTreeId ?? TreeId, optionsResolver, _tickDeferredSince);
            if (!tick.MayRun)
            {
                _tickDeferredSince = tick.DeferredSince;
                return;
            }
        }

        _tickDeferredSince = null;
        using (tick)
        {
            await ProcessNextShardCoreAsync(gated);
        }
    }

    /// <summary>
    /// Runs the empty-leaf reclaim a completed shard still owes, unless shedding
    /// defers it again.
    /// </summary>
    private async Task RunOwedReclaimAsync(bool gated)
    {
        var owed = _owedReclaim!.Value;
        EstateAdmission admission = default;
        if (gated)
        {
            admission = await _compactionShedding.AdmitTreeWorkAsync(
                EstateWorkKind.EmptyLeafReclaim, owed.PhysicalTreeId, optionsResolver, _reclaimDeferredSince);
            if (!admission.MayRun)
            {
                _reclaimDeferredSince = admission.DeferredSince;
                return;
            }
        }

        _owedReclaim = null;
        _reclaimDeferredSince = null;
        using (admission)
        {
            await ReclaimEmptyLeavesForShardAsync(owed.PhysicalTreeId, owed.ShardIndex);
        }
    }

    /// <summary>
    /// Reclaims the empty leaves of a shard whose compaction just completed, or,
    /// when shedding defers the reclaim, records it as owed.
    /// </summary>
    private async Task ReclaimOrDeferAsync(string physicalTreeId, int shardIndex, bool gated)
    {
        EstateAdmission admission = default;
        if (gated)
        {
            admission = await _compactionShedding.AdmitTreeWorkAsync(
                EstateWorkKind.EmptyLeafReclaim, physicalTreeId, optionsResolver, deferredSince: null);
            if (!admission.MayRun)
            {
                _owedReclaim = new OwedReclaim(physicalTreeId, shardIndex);
                _reclaimDeferredSince = admission.DeferredSince;
                return;
            }
        }

        using (admission)
        {
            await ReclaimEmptyLeavesForShardAsync(physicalTreeId, shardIndex);
        }
    }

    /// <summary>
    /// Drops any deferred tick or owed reclaim, for a pass that has stopped.
    /// </summary>
    private void ForgetSheddingDeferrals()
    {
        _tickDeferredSince = null;
        _owedReclaim = null;
        _reclaimDeferredSince = null;
    }

    private async Task ProcessNextShardCoreAsync(bool gated)
    {
        var physicalShards = state.State.PhysicalShardIndices;
        if (physicalShards is null || physicalShards.Length == 0)
        {
            // State pre-dates the fix - refresh from the registry.
            var (physTreeId, shards) = await ResolveShardTopologyAsync();
            state.State.PhysicalTreeId = physTreeId;
            state.State.PhysicalShardIndices = [.. shards];
            physicalShards = state.State.PhysicalShardIndices;
        }

        if (state.State.NextShardIndex >= physicalShards.Length)
        {
            await CompleteCompactionAsync();
            return;
        }

        var physicalTreeId = state.State.PhysicalTreeId ?? TreeId;
        var shardIndex = physicalShards[state.State.NextShardIndex];

        // Distinguish "compaction failed -> apply retry/skip policy" from
        // "compaction succeeded but persist failed -> revert and rethrow".
        // Lifting the success-path persist out of the outer try ensures a
        // rethrown InvalidOperationException from the snapshot/restore
        // doesn't accidentally trip the compaction-failure handler and
        // bump ShardRetries.
        bool compactionSucceeded = false;
        bool batchCompletedShard = false;
        // Snapshot the cursor *before* the batch call so we can revert
        // any in-memory mutation made inside CompactShardBatchAsync if a
        // subsequent state write fails.
        var prevCursorBeforeBatch = CaptureShardCursor();
        try
        {
            batchCompletedShard = await CompactShardBatchAsync(physicalTreeId, shardIndex, Options.TombstoneGracePeriod);
            compactionSucceeded = true;
        }
        catch (Exception ex)
        {
            // Restore the in-memory cursor; the batch method may have
            // mutated the in-shard cursor before it threw, and
            // we have not yet persisted that mutation. Reverting keeps
            // memory in sync with disk so the shard retry resumes from
            // the same cursor as before the failed attempt.
            RestoreShardCursor(prevCursorBeforeBatch);
            logger.LogWarning(ex, "Tombstone compaction failed for shard {ShardIndex} of tree {TreeId}", shardIndex, TreeId);
            if (state.State.ShardRetries < MaxRetriesPerShard)
            {
                LatticeMetrics.CompactionShardRetries.Add(1,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(TreeId)),
                    LatticeTenantLabel.ForTree(TreeId));
                var prevShardRetries = state.State.ShardRetries;
                state.State.ShardRetries++;
                try
                {
                    await state.WriteStateAsync();
                }
                catch
                {
                    state.State.ShardRetries = prevShardRetries;
                    throw;
                }
            }
            else
            {
                LatticeMetrics.CompactionShardSkipped.Add(1,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(TreeId)),
                    LatticeTenantLabel.ForTree(TreeId));
                // Exhausted retries for this shard - skip to next and
                // clear the in-shard cursor so the next shard starts
                // from its leftmost leaf.
                var prevNextShardIndex = state.State.NextShardIndex;
                var prevShardRetries = state.State.ShardRetries;
                state.State.NextShardIndex++;
                state.State.ShardRetries = 0;
                ClearShardCursor();
                try
                {
                    await state.WriteStateAsync();
                }
                catch
                {
                    state.State.NextShardIndex = prevNextShardIndex;
                    state.State.ShardRetries = prevShardRetries;
                    RestoreShardCursor(prevCursorBeforeBatch);
                    throw;
                }
            }
        }

        if (compactionSucceeded)
        {
            if (batchCompletedShard)
            {
                // Snapshot the cursor before advancing so a transient
                // WriteStateAsync failure does not leave NextShardIndex /
                // ShardRetries / cursor ahead of disk, which would cause the next
                // tick to skip a shard or believe a retry budget has been spent.
                var prevNextShardIndex = state.State.NextShardIndex;
                var prevShardRetries = state.State.ShardRetries;
                state.State.NextShardIndex++;
                state.State.ShardRetries = 0;
                ClearShardCursor();
                try
                {
                    await state.WriteStateAsync();
                }
                catch
                {
                    state.State.NextShardIndex = prevNextShardIndex;
                    state.State.ShardRetries = prevShardRetries;
                    // Revert to the position as it was BEFORE the batch, not as
                    // the batch left it: the batch cleared the cursor on
                    // reaching the end of the shard, and reverting to that
                    // cleared value would leave this activation believing the
                    // shard was finished while storage still owes the walk.
                    RestoreShardCursor(prevCursorBeforeBatch);
                    throw;
                }

                await ReclaimOrDeferAsync(physicalTreeId, shardIndex, gated);
            }
            else
            {
                // Mid-shard batch boundary: persist the in-shard cursor so
                // the next timer tick resumes from the same position. The
                // batch method has already mutated the cursor in
                // memory; on persist failure restore the prior cursor so
                // memory stays in sync with disk.
                try
                {
                    await state.WriteStateAsync();
                }
                catch
                {
                    RestoreShardCursor(prevCursorBeforeBatch);
                    throw;
                }
            }
        }
    }

    /// <summary>
    /// Folds away the leaves this shard's compaction pass has just emptied.
    /// Invoked once per shard, immediately after that shard's compaction is
    /// persisted as complete.
    /// </summary>
    /// <remarks>
    /// <para>
    /// THIS CALL IS THE ONLY PRODUCTION TRIGGER FOR EMPTY-LEAF RECLAIM. The
    /// reclaim mechanism on the shard root is otherwise reachable only from an
    /// operator call and from tests, so deleting this line does not fail any
    /// test that names <c>ReclaimEmptyLeavesAsync</c> - it simply stops leaves
    /// ever being reclaimed in the field, which is the exact defect issue 2099
    /// reports. <c>TombstoneCompactionReclaimWiringIntegrationTests</c> exists
    /// to make that deletion go red; it drives the reminder and never names the
    /// reclaim method.
    /// </para>
    /// <para>
    /// Compaction is the right host rather than a reminder of its own, because
    /// compaction is what <em>causes</em> the condition reclaim collects: a leaf
    /// becomes empty when the grace period expires and compaction sweeps its
    /// last tombstones. Reclaiming here therefore runs exactly when new
    /// candidates can exist, reuses a reminder that is already registered per
    /// tree, and adds no recurring load to a deployment - a second per-tree
    /// reminder would fan out across every tree in the estate to poll for a
    /// condition that only compaction can create.
    /// </para>
    /// <para>
    /// It is best-effort and deliberately swallows its failures. Reclaim is
    /// background maintenance whose work is idempotent and resumable: a leaf
    /// missed on this pass is still empty on the next one. Letting it throw
    /// would trip the surrounding shard retry/skip policy in
    /// <see cref="ProcessNextShardAsync"/> and spend compaction's retry budget
    /// on a failure that has nothing to do with compaction. It also runs
    /// <em>after</em> the cursor persist above, so it cannot leave compaction's
    /// progress ahead of disk however it fails.
    /// </para>
    /// <para>
    /// The per-pass cap reuses <see cref="LatticeOptions.CompactionLeafBatchSize"/>
    /// rather than introducing an option: it is already the operator's answer to
    /// "how many leaves may one tick of this loop touch", which is the same
    /// question, and it keeps the tick bounded so a shard whose whole keyspace
    /// was deleted is folded over several ticks instead of in one long turn.
    /// </para>
    /// </remarks>
    private async Task ReclaimEmptyLeavesForShardAsync(string physicalTreeId, int shardIndex)
    {
        try
        {
            var shardRoot = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shardIndex}");
            var reclaimed = await shardRoot.ReclaimEmptyLeavesAsync(_currentLeafBatchSize);
            if (reclaimed > 0)
            {
                logger.LogDebug(
                    "Reclaimed {Reclaimed} empty leaves from shard {ShardIndex} of tree {TreeId} after compaction.",
                    reclaimed, shardIndex, TreeId);
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex,
                "Empty-leaf reclaim failed for shard {ShardIndex} of tree {TreeId}; the next compaction pass retries.",
                shardIndex, TreeId);
        }
    }

    internal async Task CompleteCompactionAsync()    {
        _compactionTimer?.Dispose();
        _compactionTimer = null;
        ForgetSheddingDeferrals();

        // Snapshot before mutating so a transient WriteStateAsync failure
        // does not leave InProgress / cursor / topology cleared in-memory
        // ahead of disk. The keepalive ReceiveReminder branch reads
        // state.State.InProgress directly: with a dirty (false) in-memory
        // value it would unregister the keepalive against a still-in-progress
        // disk record, forcing the next regular reminder tick to restart the
        // pass from shard 0 instead of resuming where it left off.
        var prevInProgress = state.State.InProgress;
        var prevNextShardIndex = state.State.NextShardIndex;
        var prevShardRetries = state.State.ShardRetries;
        var prevPhysicalTreeId = state.State.PhysicalTreeId;
        var prevPhysicalShardIndices = state.State.PhysicalShardIndices;
        var prevShardCursorComplete = CaptureShardCursor();

        state.State.InProgress = false;
        state.State.NextShardIndex = 0;
        state.State.ShardRetries = 0;
        state.State.PhysicalTreeId = null;
        state.State.PhysicalShardIndices = [];
        ClearShardCursor();
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            state.State.InProgress = prevInProgress;
            state.State.NextShardIndex = prevNextShardIndex;
            state.State.ShardRetries = prevShardRetries;
            state.State.PhysicalTreeId = prevPhysicalTreeId;
            state.State.PhysicalShardIndices = prevPhysicalShardIndices;
            RestoreShardCursor(prevShardCursorComplete);
            throw;
        }

        await UnregisterKeepaliveAsync();

        LatticeMetrics.CoordinatorCompleted.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(TreeId)),
            LatticeMetrics.KindCompaction,
            LatticeTenantLabel.ForTree(TreeId));

        RecordPassDuration(_currentTriggerKind);
        _scopedShardIndices = null;
        // Reset trigger label so a stale value doesn't carry over to a
        // subsequent reminder-driven pass that forgot to set it.
        _currentTriggerKind = TriggerReminder;

        await PublishCompactionCompletedAsync();

        // This grain does no work between passes - free the activation.
        // The next reminder tick will reactivate it.
        this.DeactivateOnIdle();
    }

    private async Task PublishCompactionCompletedAsync()
    {
        var opts = Options;
        if (!await _eventsGate.IsEnabledAsync(grainFactory, TreeId, opts)) return;
        var evt = LatticeEventPublisher.CreateEvent(LatticeTreeEventKind.CompactionCompleted, TreeId);
        await LatticeEventPublisher.PublishAsync(context.ActivationServices, opts, evt, logger);
    }

    private async Task UnregisterKeepaliveAsync()
    {
        try
        {
            var reminder = await reminderRegistry.GetReminder(context.GrainId, KeepaliveReminderName);
            if (reminder is not null)
            {
                await reminderRegistry.UnregisterReminder(context.GrainId, reminder);
            }
        }
        catch (Exception ex)
        {
            // Best effort - the keepalive will be cleaned up on the next tick
            // if it fires while InProgress is false.
            logger.LogWarning(ex, "Failed to unregister keepalive reminder for tree {TreeId}", TreeId);
        }
    }

    public async Task UnregisterReminderAsync()
    {
        try
        {
            var reminder = await reminderRegistry.GetReminder(context.GrainId, ReminderName);
            if (reminder is not null)
                await reminderRegistry.UnregisterReminder(context.GrainId, reminder);
        }
        catch (Exception ex) { logger.LogWarning(ex, "Failed to unregister compaction reminder for tree {TreeId}", TreeId); }

        await UnregisterKeepaliveAsync();

        _compactionTimer?.Dispose();
        _compactionTimer = null;
        ForgetSheddingDeferrals();

        this.DeactivateOnIdle();
    }

    /// <inheritdoc />
    public async Task HoldReceivingShardAsync(string physicalTreeId, int shardIndex, int sourceShardIndex)
    {
        ArgumentNullException.ThrowIfNull(physicalTreeId);

        var key = $"{physicalTreeId}/{shardIndex}";
        var known = state.State.ReceivingShards.TryGetValue(key, out var sources);
        if (known && sources!.Contains(sourceShardIndex)) return;

        state.State.ReceivingShards[key] = [.. sources ?? [], sourceShardIndex];
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            if (known) state.State.ReceivingShards[key] = sources!;
            else state.State.ReceivingShards.Remove(key);
            throw;
        }
    }

    /// <summary>
    /// Whether a migration is still moving slots to the shard. The source's own migration record
    /// decides, so a migration that ended or was abandoned needs to tell nobody. A source that
    /// cannot answer counts as still migrating.
    /// </summary>
    private async Task<bool> IsReceivingShardAsync(string physicalTreeId, int shardIndex)
    {
        var key = $"{physicalTreeId}/{shardIndex}";
        if (!state.State.ReceivingShards.TryGetValue(key, out var sources)) return false;

        try
        {
            foreach (var source in sources)
            {
                if (await grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{source}")
                        .GetMigrationTargetShardIndexAsync() == shardIndex)
                {
                    return true;
                }
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex,
                "Could not establish whether shard {ShardKey} is still receiving a migration's rows; compaction skips it in this pass.",
                key);
            return true;
        }

        state.State.ReceivingShards.Remove(key);
        try
        {
            await state.WriteStateAsync();
        }
        catch
        {
            state.State.ReceivingShards[key] = sources;
            throw;
        }

        return false;
    }

    private async Task<bool> CompactShardBatchAsync(string physicalTreeId, int shardIndex, TimeSpan gracePeriod)
    {
        // The shard's dirty marks stay, so the pass after the migration compacts it.
        if (await IsReceivingShardAsync(physicalTreeId, shardIndex))
        {
            ClearShardCursor();
            return true;
        }

        // Compaction is a maintenance pass: every WAL envelope emitted
        // by the leaf-level reap loop must be classified
        // `MutationCategory.Maintenance` so producer-side replication
        // filtering can short-circuit it. The scope flows via
        // `RequestContext` into the leaf grain call, where the inner
        // `LatticeMaintenanceContext.BeginScope()` in
        // `BPlusLeafGrain.CompactTombstonesAsync` is then a structural
        // no-op (the bit is already set). Belt-and-braces: the outer
        // scope here covers any future leaf path that emits without its
        // own inner scope.
        using var maintenanceScope = LatticeMaintenanceContext.BeginScope();

        // Trigger-label scope: only opened when at least one policy knob
        // is non-default, so the v3.4.0 reminder-only deployment leaves
        // the per-leaf instruments un-tagged and existing dashboards
        // that filter on `trigger=""` keep matching exactly.
        var opts = Options;
        IDisposable? triggerScope = null;
        if (opts.MinTombstoneRatioForCompaction > 0.0 || opts.MaxLeafEntriesBeforeForcedCompaction > 0)
        {
            triggerScope = LatticeCompactionTriggerContext.BeginScope(_currentTriggerKind);
        }
        try
        {
            var shardKey = $"{physicalTreeId}/{shardIndex}";
            var shardRoot = grainFactory.GetGrain<IShardRootGrain>(shardKey);

            // Path selection. On the first batch entering this shard
            // (CurrentShardDirtyLeaves==null AND no in-shard cursor),
            // pull the shard-root dirty-leaves snapshot. A non-empty
            // snapshot locks the shard into the fast path; an empty
            // snapshot falls back to the legacy chain walk so a tree
            // with no accumulated signal yet (fresh activation, upgraded
            // silo) still progresses.
            //
            // Discard a leaf-id cursor left by an older build and restart the
            // shard. Per-leaf compaction is idempotent, so the cost is a
            // re-walk; trusting the id would risk a resumed walk reporting the
            // shard done against a leaf that activated empty (issue 1973).
            if (!string.IsNullOrEmpty(state.State.NextLeafIdInShard))
            {
                ClearShardCursor();
            }

            var resumeFrom = state.State.NextLeafKeyInShard;
            string[]? dirtyLeaves = state.State.CurrentShardDirtyLeaves;
            if (dirtyLeaves is null && string.IsNullOrEmpty(resumeFrom) && !IsTurnOfFullWalk(shardIndex))
            {
                var snapshot = await shardRoot.GetDirtyLeavesSinceLastCompactionAsync();
                LatticeMetrics.CompactionShardDirtyLeaves.Record(snapshot.DirtyLeaves.Count,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(physicalTreeId)),
                    LatticeTenantLabel.ForTree(physicalTreeId));
                if (snapshot.DirtyLeaves.Count > 0)
                {
                    dirtyLeaves = new string[snapshot.DirtyLeaves.Count];
                    for (int i = 0; i < snapshot.DirtyLeaves.Count; i++)
                        dirtyLeaves[i] = snapshot.DirtyLeaves[i].ToString();
                    state.State.CurrentShardDirtyLeaves = dirtyLeaves;
                    state.State.CurrentShardDirtyAdvance = snapshot.ObservedAdvance;
                }
            }

            var pathTag = dirtyLeaves is not null ? LatticeMetrics.PathDirtySetTag : LatticeMetrics.PathWalkTag;
            using var pathScope = LatticeCompactionPathContext.BeginScope(
                dirtyLeaves is not null ? LatticeMetrics.PathDirtySet : LatticeMetrics.PathWalk);

            var batchSize = _currentLeafBatchSize > 0 ? _currentLeafBatchSize : LatticeOptions.DefaultCompactionLeafBatchSize;

            // Read once per batch, after the pass pinned its physical tree, so a
            // batch never reaps under a ceiling read before a lineage change of
            // the tree it compacts (issue #4615). A failed read throws and the
            // batch reaps nothing.
            var reapCeiling = await ResolveReapCeilingAsync();

            // Both paths spend the same shared budget, so the leaf cap and the
            // wall-clock net are one implementation rather than a hand-rolled
            // counter per path (issue 1973).
            var budget = LeafWalkBudget.ForBackgroundDrain(batchSize, Options);

            if (dirtyLeaves is not null)
            {
                // Dirty-leaves fast path. This walk is over a persisted, finite
                // list the shard root nominated, not over sibling pointers, so
                // its resume position is an index into that list rather than a
                // key: there is no chain to re-descend, and the list itself -
                // not a chain of virtual grains - is what bounds the walk.
                var dirtyIndex = state.State.CurrentShardDirtyIndex;
                if (dirtyIndex < 0 || dirtyIndex > dirtyLeaves.Length) dirtyIndex = 0;

                while (dirtyIndex < dirtyLeaves.Length)
                {
                    var dirtyLeafId = GrainId.Parse(dirtyLeaves[dirtyIndex]);

                    // A leaf an earlier pass found rowless is not called again
                    // until its backoff elapses (issue #6875): calling it would
                    // only re-activate it to fail closed once more. Its dirty mark
                    // is retained above the pass watermark exactly as for any
                    // other skipped leaf, so the pass after the backoff
                    // re-nominates it and re-probes it.
                    if (RowlessLeaves.IsQuarantined(physicalTreeId, dirtyLeafId))
                    {
                        RecordSkippedLeaf(physicalTreeId, pathTag, triggerScope is not null);
                        await shardRoot.RetainDirtyLeafAsync(dirtyLeafId, state.State.CurrentShardDirtyAdvance);
                        dirtyIndex++;
                        budget.RecordLeafVisited();
                        if (dirtyIndex < dirtyLeaves.Length && budget.ShouldYield()) break;
                        continue;
                    }

                    var dirtyLeaf = grainFactory.GetGrain<IBPlusLeafGrain>(dirtyLeafId);
                    var leafResult = LeafCompactionResult.Complete(0);
                    var leafFaulted = false;
                    try
                    {
                        leafResult = await CompactLeafAsync(dirtyLeaf, gracePeriod, reapCeiling);
                        RowlessLeaves.Release(physicalTreeId, dirtyLeafId);
                    }
                    catch (Exception leafEx)
                    {
                        leafFaulted = true;
                        if (leafEx is LeafStateRowLostException)
                        {
                            try
                            {
                                if (await shardRoot.DiscardUnroutedDirtyLeafAsync(dirtyLeafId))
                                {
                                    dirtyIndex++;
                                    budget.RecordLeafVisited();
                                    if (dirtyIndex < dirtyLeaves.Length && budget.ShouldYield()) break;
                                    continue;
                                }
                            }
                            catch (Exception routingEx)
                            {
                                logger.LogWarning(routingEx,
                                    "Could not prove rowless leaf {LeafId} of shard {ShardKey} unrouted; its dirty mark will be retained.",
                                    dirtyLeafId, shardKey);
                            }

                            // Still routed (or not provably unrouted): a rowless
                            // leaf the tree still delivers keys to. Its data
                            // operations keep failing closed; maintenance stops
                            // re-activating it every pass (issue #6875).
                            QuarantineRowlessLeaf(physicalTreeId, shardIndex, dirtyLeafId, (LeafStateRowLostException)leafEx);
                        }

                        // A leaf that will not compact is a LEAF-scoped fault and
                        // must not abort the shard's walk. Re-throwing here left
                        // dirtyIndex pinned on the blocker for the life of the
                        // process: the index only reaches storage at a batch
                        // boundary the throw skips, so every pass re-nominated the
                        // identical list, starved every leaf behind the blocker,
                        // and spent a *shard*-scoped retry budget on a *leaf*-scoped
                        // fault (issue 2926).
                        //
                        // Advancing past it is only safe once the blocker's own
                        // dirty mark has been lifted above the watermark this pass
                        // will drain to. Without that, completing the shard calls
                        // ClearDirtyLeavesUpToAsync(advance), which removes every
                        // entry marked at-or-before it - the blocker included - so
                        // the one leaf the exercise exists to reclaim becomes the
                        // one leaf silently forgotten, and the shard reports clean
                        // success while doing it. That trade improves every
                        // observable while degrading the thing being measured, so
                        // it is refused below: when the mark cannot be retained the
                        // fault is re-raised and the pre-2926 head-of-line stall
                        // stands. A loud stall beats a quiet omission.
                        RecordSkippedLeaf(physicalTreeId, pathTag, triggerScope is not null);
                        try
                        {
                            await shardRoot.RetainDirtyLeafAsync(
                                dirtyLeafId, state.State.CurrentShardDirtyAdvance);
                        }
                        catch (Exception retainEx)
                        {
                            logger.LogWarning(retainEx,
                                "Leaf {LeafId} of shard {ShardKey} refused to compact ({LeafFault}) and its dirty mark could not be retained above the pass watermark; failing the batch so the drain cannot discard it.",
                                dirtyLeafId, shardKey, leafEx.Message);
                            throw;
                        }

                        logger.LogWarning(leafEx,
                            "Leaf {LeafId} of shard {ShardKey} refused to compact; recorded as skipped and its dirty mark retained above the pass watermark, so the walk continues and the next pass re-nominates it.",
                            dirtyLeafId, shardKey);
                    }

                    if (!leafFaulted && !leafResult.Completed)
                    {
                        // The leaf stopped on its own work budget with condemned
                        // entries still in place (issue 4135), or has some that are
                        // too young to go (issue #7144). It did not fail,
                        // so there is nothing to record as a fault - the leaf
                        // itself already tagged this visit `outcome=partial`,
                        // which is what keeps it distinguishable from the
                        // `outcome=skipped` above rather than conflated with it.
                        //
                        // But completing the shard calls
                        // ClearDirtyLeavesUpToAsync(advance), which would remove
                        // this leaf's mark and silently forget the outstanding
                        // work. Re-mark it strictly above the watermark this
                        // pass drains to, exactly as the skip path does, so the
                        // existing strictly-greater preservation rule retains it
                        // and the next pass re-nominates it. The ordering is
                        // what carries the guarantee, so the completion branch
                        // below needs to know nothing about which leaves were
                        // truncated.
                        //
                        // Nothing durable is written to record the truncation
                        // itself, deliberately: a marker would need a state
                        // write, and that write fails under precisely the write
                        // pressure that causes the truncation. Declining to
                        // drain is an omission rather than a write, so it cannot
                        // fail in the case it exists for. A retain failure is
                        // still fatal to the batch for the same reason it is on
                        // the skip path - a loud stall beats a quiet omission.
                        try
                        {
                            await shardRoot.RetainDirtyLeafAsync(
                                dirtyLeafId, state.State.CurrentShardDirtyAdvance);
                        }
                        catch (Exception retainEx)
                        {
                            logger.LogWarning(retainEx,
                                "Leaf {LeafId} of shard {ShardKey} has entries left to remove, and its dirty mark could not be retained above the pass watermark; failing the batch so the drain cannot discard it.",
                                dirtyLeafId, shardKey);
                            throw;
                        }

                        // Guarded on the level because the args-array overload
                        // allocates at the call site whether or not Debug is
                        // enabled, and this fires once per truncated leaf - which
                        // on the saturated tree this bound exists for is every
                        // leaf in the batch.
                        if (logger.IsEnabled(LogLevel.Debug))
                        {
                            logger.LogDebug(
                                "Leaf {LeafId} of shard {ShardKey} reaped {EntriesRemoved} entries and left others: they are too young, its work budget was spent, or a division has not ended; its dirty mark is retained above the pass watermark so the next pass re-nominates it.",
                                dirtyLeafId, shardKey, leafResult.EntriesRemoved);
                        }
                    }

                    // Charged for a skipped leaf as well as a compacted one: a
                    // skip still costs the grain call the leaf cap exists to
                    // bound, and before 2926 a failing leaf left the loop by
                    // throwing, so the cap was never charged for the very case
                    // that can repeat across a whole shard.
                    dirtyIndex++;
                    budget.RecordLeafVisited();

                    // resultsCollected is 1 because the unit of progress here is
                    // a leaf compacted and the index advanced, not a row
                    // returned. Only stop where the next batch can resume: an
                    // exhausted list falls through to the completion branch
                    // rather than yielding a cursor pointing past its end.
                    if (dirtyIndex < dirtyLeaves.Length && budget.ShouldYield()) break;
                }

                if (dirtyIndex >= dirtyLeaves.Length)
                {
                    // Dirty-set path completion: drain the shard-root dirty
                    // set up to the watermark we observed at snapshot time.
                    // Read the watermark before clearing, which now drops the
                    // snapshot with the rest of the in-shard position.
                    // Best-effort - a transient failure here just leaves the
                    // entries in place for the next pass to re-walk.
                    //
                    // Leaves skipped during this walk are NOT drained: each was
                    // re-marked strictly above `advance` before the walk moved
                    // past it, so the existing strictly-greater preservation
                    // rule in ClearDirtyLeavesUpToAsync retains exactly them and
                    // the next pass re-nominates them (issue 2926). Nothing here
                    // needs to know which leaves those were - the ordering is
                    // what carries the guarantee.
                    var advance = state.State.CurrentShardDirtyAdvance;
                    ClearShardCursor();
                    try
                    {
                        await shardRoot.ClearDirtyLeavesUpToAsync(advance);
                    }
                    catch (Exception ex)
                    {
                        logger.LogWarning(ex,
                            "Failed to clear shard-root dirty-leaves watermark for {ShardKey}",
                            shardKey);
                    }
                    return true;
                }

                // Batch boundary on the fast path. The persistence of the
                // cursor itself is deferred to the caller
                // (ProcessNextShardAsync) so the batch + cursor write is one
                // atomic state transition rather than two.
                state.State.NextLeafKeyInShard = null;
                state.State.CurrentShardDirtyIndex = dirtyIndex;
                return false;
            }

            // Legacy chain walk, bounded by the same budget and resumed by KEY.
            // A key is re-descended onto whichever leaf now owns it, so a leaf
            // that no longer resolves cannot end the walk early and leave the
            // rest of the shard silently uncompacted - the failure mode the old
            // leaf-id cursor had to be defended against case by case
            // (issues 1970, 1973).
            var walk = await BoundedLeafWalk.StartAsync(grainFactory, shardRoot, resumeFrom, budget);
            while (walk.HasLeaf)
            {
                var leafId = walk.CurrentLeafId!.Value;

                // The chain walk cannot step past a rowless leaf - only its own
                // row names its successor - so the shard's retry-then-skip
                // handling still applies, as it always has. What the quarantine
                // removes is the re-activation: a leaf an earlier pass found
                // rowless fails the batch here without being called until its
                // backoff elapses (issue #6875).
                if (RowlessLeaves.IsQuarantined(physicalTreeId, leafId))
                {
                    RecordSkippedLeaf(physicalTreeId, pathTag, triggerScope is not null);
                    throw new InvalidOperationException(
                        $"Leaf {leafId} of shard {shardKey} is quarantined from maintenance because it has no state row; "
                        + "the compaction chain walk cannot advance past it (issue #6875).");
                }

                var leaf = walk.CurrentLeaf;
                LeafCompactionPage page;
                try
                {
                    // A partial result needs no handling here, and that is a
                    // property of this path rather than an omission. The legacy
                    // walk has no dirty set to drain, so there is no mark that
                    // completing the shard could discard; a leaf that stopped on
                    // its work budget simply did not stamp its
                    // LastCompactionVersion, and the next pass over this shard
                    // re-scans it for exactly that reason (issue 4135). The leaf
                    // tags its own visit `outcome=partial`, so the condition is
                    // still observable from here. The leaf's chain link comes
                    // back in the same turn, so advancing costs no further call.
                    page = await WalFenceSeamRetry.RunAsync(
                        () => leaf.CompactTombstonesAndNextSiblingAsync(gracePeriod, reapCeiling),
                        WalFenceSeamRetry.CallerMaintenance,
                        TreeId);
                }
                catch (Exception ex)
                {
                    RecordSkippedLeaf(physicalTreeId, pathTag, triggerScope is not null);
                    if (ex is LeafStateRowLostException rowLost)
                    {
                        QuarantineRowlessLeaf(physicalTreeId, shardIndex, leafId, rowLost);
                    }

                    throw;
                }

                RowlessLeaves.Release(physicalTreeId, leafId);

                if (!await walk.MoveNextAsync(page.Link)) break;
            }

            // Cursor semantics:
            //   walk.Completed -> end of shard reached, return done=true.
            //   otherwise      -> batch boundary, persist the resume key.
            // The persistence of the cursor itself is deferred to the
            // caller (ProcessNextShardAsync) so the batch + cursor write
            // is one atomic state transition rather than two.
            state.State.CurrentShardDirtyIndex = 0;
            state.State.NextLeafKeyInShard = walk.Completed ? null : walk.ResumeFromInclusive;
            return walk.Completed;
        }
        finally
        {
            triggerScope?.Dispose();
        }
    }

    /// <summary>
    /// The silo's record of leaves a maintenance walk found rowless (issue #6875).
    /// </summary>
    private RowlessLeafQuarantine RowlessLeaves =>
        _rowlessLeaves ??= RowlessLeafQuarantine.Resolve(context.ActivationServices);

    private RowlessLeafQuarantine? _rowlessLeaves;

    /// <summary>
    /// Quarantines a routed leaf compaction found rowless, counting it and warning
    /// once per leaf. Its data operations are untouched and still fail closed; only
    /// compaction stops calling it until its backoff elapses.
    /// </summary>
    private void QuarantineRowlessLeaf(string physicalTreeId, int shardIndex, GrainId leafId, LeafStateRowLostException fault)
    {
        if (RowlessLeaves.Quarantine(physicalTreeId, optionsResolver.GetMetricTreeId(physicalTreeId), shardIndex, leafId))
        {
            logger.LogWarning(
                fault,
                "Leaf {LeafId} of shard {ShardIndex} of tree '{TreeId}' is routed but has no state row, so tombstone "
                + "compaction quarantined it: maintenance skips it, with backoff, until it is seen with a row again. "
                + "Reads and writes routed to its key range still fail closed. Remedy: restore the leaf, or the tree, from "
                + "a backup; for a derived or rebuildable tree, rebuild the tree (issue #6875).",
                leafId,
                shardIndex,
                physicalTreeId);
        }
    }

    /// <summary>
    /// Tags the per-leaf visited counter with <c>outcome=skipped</c> for a leaf
    /// the coordinator gave up on, so operators can distinguish it from a leaf
    /// that legitimately had nothing to reap (<c>outcome=noop</c>), actively
    /// reaped and finished (<c>outcome=reaped</c>), or reaped what its bounded
    /// turn allowed and stopped with work outstanding (<c>outcome=partial</c>,
    /// tagged by the leaf itself).
    /// <para>
    /// <c>skipped</c> means the leaf call threw or timed out. Since issue 4135 a
    /// normal budget boundary returns with <c>Completed=false</c> and is tagged
    /// <c>partial</c>, so that capacity signal is distinct from skip. A turn that
    /// still overruns the request timeout - for example because its effective
    /// background-drain duration is non-positive and therefore unbounded - still
    /// arrives here as a leaf exception and is counted as <c>skipped</c>.
    /// </para>
    /// <para>
    /// On the legacy chain walk the caller re-throws afterwards, so the
    /// surrounding shard-level retry/skip logic in <c>ProcessNextShardAsync</c>
    /// still drives the shard.retries / shard.skipped counters. On the
    /// dirty-set fast path it does not: since issue 2926 a leaf fault is
    /// absorbed, the leaf's dirty mark is retained above the pass watermark,
    /// and the walk continues, so this counter is the ONLY signal that a
    /// specific leaf is wedged. It fires once per blocker per pass for as long
    /// as the blocker persists, which is what keeps the condition loud now that
    /// it no longer also stalls the shard.
    /// </para>
    /// </summary>
    private void RecordSkippedLeaf(string physicalTreeId, KeyValuePair<string, object?> pathTag, bool tagTrigger)
    {
        var treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, optionsResolver.GetMetricTreeId(physicalTreeId));
        var tenantTag = LatticeTenantLabel.ForTree(physicalTreeId);
        if (tagTrigger)
        {
            var trig = _currentTriggerKind switch
            {
                TriggerReminder => LatticeMetrics.TriggerReminderTag,
                TriggerRatio => LatticeMetrics.TriggerRatioTag,
                TriggerSize => LatticeMetrics.TriggerSizeTag,
                TriggerOperator => LatticeMetrics.TriggerOperatorTag,
                _ => new KeyValuePair<string, object?>(LatticeMetrics.TagTrigger, _currentTriggerKind),
            };
            LatticeMetrics.CompactionLeavesVisited.Add(
                1,
                new System.Diagnostics.TagList
                {
                    treeTag,
                    LatticeMetrics.OutcomeSkipped,
                    trig,
                    pathTag,
                    tenantTag,
                });
        }
        else
        {
            LatticeMetrics.CompactionLeavesVisited.Add(
                1,
                new System.Diagnostics.TagList
                {
                    treeTag,
                    LatticeMetrics.OutcomeSkipped,
                    pathTag,
                    tenantTag,
                });
        }
    }

    /// <summary>
    /// Resolves the physical tree id and the list of distinct physical shard
    /// indices for the current tree from the registry. Falls back to the
    /// logical tree id and a default identity <see cref="ShardMap"/> when
    /// the registry has no record (e.g. an unregistered tree in a test
    /// harness).
    /// <para>
    /// <c>ResolveAsync</c> and <c>GetShardMapAsync</c> are projections of the
    /// registry entry, so one <c>GetEntryAsync</c> serves both; see
    /// <see cref="RegistryEntryShardMap"/>. A registered tree costs one
    /// registry turn rather than three.
    /// </para>
    /// </summary>
    private async Task<(string physicalTreeId, IReadOnlyList<int> physicalShards)> ResolveShardTopologyAsync()
    {
        var registry = grainFactory.GetLatticeRegistry();
        var entry = await registry.GetEntryAsync(TreeId);
        var physicalTreeId = entry?.PhysicalTreeId is { Length: > 0 } physical ? physical : TreeId;
        var map = await RegistryEntryShardMap.ResolveAsync(registry, optionsResolver, TreeId, entry);
        return (physicalTreeId, map.GetPhysicalShardIndices());
    }

    /// <summary>
    /// The tree's reap ceiling from the host's <see cref="ITombstoneReapGate"/>,
    /// or <see langword="null"/> (ungated) on a host without one.
    /// </summary>
    private Task<HybridLogicalClock?> ResolveReapCeilingAsync()
    {
        var gate = context.ActivationServices?.GetService<ITombstoneReapGate>();
        return gate is null ? Task.FromResult<HybridLogicalClock?>(null) : gate.GetReapCeilingAsync(TreeId);
    }

    /// <summary>
    /// Compacts one leaf, under the reap ceiling when the tree has one. An
    /// ungated tree takes the original call, unchanged.
    /// </summary>
    private Task<LeafCompactionResult> CompactLeafAsync(
        IBPlusLeafGrain leaf, TimeSpan gracePeriod, HybridLogicalClock? reapCeiling) =>
        WalFenceSeamRetry.RunAsync(
            () => reapCeiling is { } ceiling
                ? leaf.CompactTombstonesBelowAsync(gracePeriod, ceiling)
                : leaf.CompactTombstonesAsync(gracePeriod),
            WalFenceSeamRetry.CallerMaintenance,
            TreeId);

    private static TimeSpan ClampPeriod(TimeSpan gracePeriod) =>
        gracePeriod < TimeSpan.FromMinutes(1) ? TimeSpan.FromMinutes(1) : gracePeriod;
}
