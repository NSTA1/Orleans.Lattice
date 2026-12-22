using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Orleans.Lattice;

/// <summary>
/// The per-silo estate load governor (epic #6907, item #6910): one
/// <see cref="EstateLoadTargetMachine"/> per storage target, the
/// <see cref="IEstateLoadGate"/> every consumer of background estate work asks,
/// and the <see cref="IEstateLoadInput"/> the storage-pressure inputs feed.
/// </summary>
/// <remarks>
/// <para>
/// <b>Cost when nothing sheds.</b> Admission while every target is
/// <see cref="EstateLoadState.Normal"/> is one volatile read of the silo-wide
/// count of non-normal targets and allocates nothing. Only while some target is
/// shedding or resuming does admission look the touched targets up and take
/// their locks.
/// </para>
/// <para>
/// <b>Time.</b> Every decision reads the injected <see cref="TimeProvider"/>,
/// and a one-shot timer re-armed every
/// <see cref="EstateLoadTargetMachine.WindowLength"/> brings non-normal targets
/// forward even when nothing asks, so the state gauge and the exit log stay
/// current on an idle silo. The timer does nothing while every target is
/// normal.
/// </para>
/// <para>
/// <b>Options</b> are read once, from the default (unnamed)
/// <see cref="LatticeOptions"/>, when the silo builds the singleton. Disabled
/// (<see cref="LatticeOptions.EstateLoadSheddingEnabled"/> false), every
/// admission is <see cref="EstateAdmissionDecision.Admit"/> and every input is
/// ignored.
/// </para>
/// <para>
/// <b>Observability.</b> Transitions are counted on
/// <see cref="LatticeMetrics.EstateLoadSheddingTransitions"/>; gate outcomes on
/// <see cref="LatticeMetrics.EstateDeferredWork"/> and
/// <see cref="LatticeMetrics.EstateDeferralAge"/>; the current state of every
/// target that has tripped on this silo on the
/// <see cref="LatticeMetrics.EstateLoadSheddingStateGaugeName"/> gauge. Entry
/// into shedding logs a Warning naming the target, cause and input readings;
/// the release back to normal logs an Information line with the episode's
/// duration and deferred counts.
/// </para>
/// </remarks>
internal sealed class EstateLoadGovernor : IEstateLoadGate, IEstateLoadInput, IDisposable
{
    /// <summary>Targets an admission may name before its bookkeeping leaves the stack.</summary>
    private const int StackTargetLimit = 32;

    private const byte HeldNothing = 0;
    private const byte HeldReleaseSlot = 1;
    private const byte HeldTrickleToken = 2;

    private static readonly KeyValuePair<string, object?> NormalStateTag = new(LatticeMetrics.TagEstateState, "normal");
    private static readonly KeyValuePair<string, object?> SheddingStateTag = new(LatticeMetrics.TagEstateState, "shedding");
    private static readonly KeyValuePair<string, object?> ResumingStateTag = new(LatticeMetrics.TagEstateState, "resuming");

    private static readonly KeyValuePair<string, object?> ThrottleCauseTag = new(LatticeMetrics.TagEstateCause, "throttle");
    private static readonly KeyValuePair<string, object?> StorageStallCauseTag = new(LatticeMetrics.TagEstateCause, "storage_stall");
    private static readonly KeyValuePair<string, object?> WalSaturationCauseTag = new(LatticeMetrics.TagEstateCause, "wal_saturation");
    private static readonly KeyValuePair<string, object?> BackgroundStallCauseTag = new(LatticeMetrics.TagEstateCause, "background_stall");
    private static readonly KeyValuePair<string, object?> RecoveredCauseTag = new(LatticeMetrics.TagEstateCause, "recovered");
    private static readonly KeyValuePair<string, object?> ReleasedCauseTag = new(LatticeMetrics.TagEstateCause, "released");

    private static readonly KeyValuePair<string, object?> WalGcPassWorkTag = new(LatticeMetrics.TagEstateWork, "wal_gc_pass");
    private static readonly KeyValuePair<string, object?> GcReactivationDriveWorkTag = new(LatticeMetrics.TagEstateWork, "gc_reactivation_drive");
    private static readonly KeyValuePair<string, object?> CoverageLagDriveWorkTag = new(LatticeMetrics.TagEstateWork, "coverage_lag_drive");
    private static readonly KeyValuePair<string, object?> StorageUsagePollWorkTag = new(LatticeMetrics.TagEstateWork, "storage_usage_poll");
    private static readonly KeyValuePair<string, object?> TombstoneCompactionWorkTag = new(LatticeMetrics.TagEstateWork, "tombstone_compaction");
    private static readonly KeyValuePair<string, object?> EmptyLeafReclaimWorkTag = new(LatticeMetrics.TagEstateWork, "empty_leaf_reclaim");
    private static readonly KeyValuePair<string, object?> ShardHealingFoldWorkTag = new(LatticeMetrics.TagEstateWork, "shard_healing_fold");
    private static readonly KeyValuePair<string, object?> HotShardSplitWorkTag = new(LatticeMetrics.TagEstateWork, "hot_shard_split");

    private static readonly KeyValuePair<string, object?> DeferredDispositionTag = new(LatticeMetrics.TagEstateDisposition, "deferred");
    private static readonly KeyValuePair<string, object?> OverdueDispositionTag = new(LatticeMetrics.TagEstateDisposition, "overdue");
    private static readonly KeyValuePair<string, object?> ResumedDispositionTag = new(LatticeMetrics.TagEstateDisposition, "resumed");

    private static readonly object RegistrationLock = new();
    private static bool _deferredWorkPrimed;

    private readonly ConcurrentDictionary<StorageTargetKey, EstateLoadTargetMachine> _machines = new();
    private readonly ConcurrentDictionary<long, StorageTargetKey[]> _tickets = new();
    private readonly ILogger<EstateLoadGovernor> _logger;
    private readonly TimeProvider _time;
    private readonly TimeSpan _recoveryWindow;
    private readonly TimeSpan _maxDeferral;
    private readonly ITimer? _timer;
    private int _nonNormalTargets;
    private int _sheddingTargets;
    private long _lastTicket;
    private long _lastStampTicks;
    private int _disposed;

    /// <summary>
    /// Builds the silo's governor from the default (unnamed) options.
    /// </summary>
    /// <param name="options">The Lattice options monitor.</param>
    /// <param name="logger">The governor's logger.</param>
    /// <param name="timeProvider">The clock; <see cref="TimeProvider.System"/> when omitted.</param>
    public EstateLoadGovernor(
        IOptionsMonitor<LatticeOptions> options,
        ILogger<EstateLoadGovernor> logger,
        TimeProvider? timeProvider = null)
        : this(ReadOptions(options), logger, timeProvider ?? TimeProvider.System)
    {
    }

    /// <summary>Builds a governor from explicit options. Test seam.</summary>
    /// <param name="options">The options to read the estate load-shedding knobs from.</param>
    /// <param name="logger">The governor's logger.</param>
    /// <param name="timeProvider">The clock.</param>
    internal EstateLoadGovernor(LatticeOptions options, ILogger<EstateLoadGovernor> logger, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(timeProvider);
        _logger = logger;
        _time = timeProvider;
        IsEnabled = options.EstateLoadSheddingEnabled;
        _recoveryWindow = options.EstateLoadSheddingRecoveryWindow;
        _maxDeferral = options.EstateLoadSheddingMaxDeferral;
        EnsureInstrumentsRegistered();
        LiveGovernors.TryAdd(this, 0);
        if (IsEnabled)
        {
            _timer = _time.CreateTimer(
                static state => ((EstateLoadGovernor)state!).OnWindow(),
                this,
                EstateLoadTargetMachine.WindowLength,
                Timeout.InfiniteTimeSpan);
        }
    }

    /// <inheritdoc />
    public bool IsEnabled { get; }

    /// <inheritdoc />
    public bool IsAnyTargetShedding => Volatile.Read(ref _sheddingTargets) > 0;

    /// <summary>Targets on this silo that are shedding or resuming now.</summary>
    internal int NonNormalTargetCount => Volatile.Read(ref _nonNormalTargets);

    /// <inheritdoc />
    public EstateLoadState GetState(StorageTargetKey target)
    {
        if (!IsEnabled || Volatile.Read(ref _nonNormalTargets) == 0 || target.IsEmpty)
            return EstateLoadState.Normal;

        return _machines.TryGetValue(target, out var machine) ? machine.State : EstateLoadState.Normal;
    }

    /// <inheritdoc />
    public EstateAdmission TryAdmit(EstateWorkKind kind, StorageTargetKey target, DateTimeOffset? deferredSince)
        => TryAdmit(kind, new ReadOnlySpan<StorageTargetKey>(in target), deferredSince);

    /// <inheritdoc />
    public EstateAdmission TryAdmit(EstateWorkKind kind, ReadOnlySpan<StorageTargetKey> targets, DateTimeOffset? deferredSince)
    {
        if (!IsEnabled)
            return EstateAdmission.Admit(deferredSince);

        if (Volatile.Read(ref _nonNormalTargets) == 0)
        {
            if (deferredSince is { } since)
                RecordRan(kind, EstateDeferralDisposition.Resumed, since, _time.GetUtcNow());

            return EstateAdmission.Admit(deferredSince);
        }

        return AdmitContended(kind, targets, deferredSince);
    }

    /// <inheritdoc />
    public void ReleaseTrickleTokens(long ticket)
    {
        if (ticket <= 0 || !_tickets.TryRemove(ticket, out var targets))
            return;

        foreach (var target in targets)
        {
            if (!_machines.TryGetValue(target, out var machine))
                continue;

            lock (machine)
            {
                machine.ReturnTrickleToken(ticket);
            }
        }
    }

    /// <inheritdoc />
    public void ReportTrip(StorageTargetKey target, EstateLoadCause cause, string? evidence)
    {
        if (cause is not (EstateLoadCause.Throttle or EstateLoadCause.StorageStall
            or EstateLoadCause.WalSaturation or EstateLoadCause.BackgroundStall))
        {
            throw new ArgumentOutOfRangeException(nameof(cause), cause, "Only an input's trip cause can move a storage target into estate load shedding.");
        }

        if (!IsEnabled || target.IsEmpty)
            return;

        var machine = _machines.GetOrAdd(
            target,
            static (key, self) => new EstateLoadTargetMachine(key, self._recoveryWindow, self._maxDeferral),
            this);
        var now = _time.GetUtcNow();
        EstateLoadTransition? transition;
        lock (machine)
        {
            transition = machine.Trip(now, cause, evidence);
            Count(transition);
        }

        Publish(transition);
    }

    /// <inheritdoc />
    public void ReportClean(StorageTargetKey target)
    {
        if (!IsEnabled || target.IsEmpty || Volatile.Read(ref _nonNormalTargets) == 0
            || !_machines.TryGetValue(target, out var machine))
        {
            return;
        }

        Evaluate(machine, _time.GetUtcNow());
    }

    /// <summary>
    /// Brings every non-normal target forward to now. Driven by the window
    /// timer; a no-op while every target is normal.
    /// </summary>
    internal void Advance()
    {
        if (!IsEnabled || Volatile.Read(ref _nonNormalTargets) == 0)
            return;

        var now = _time.GetUtcNow();
        foreach (var pair in _machines)
        {
            if (pair.Value.State != EstateLoadState.Normal)
                Evaluate(pair.Value, now);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        _timer?.Dispose();
        LiveGovernors.TryRemove(this, out _);
    }

    /// <summary>
    /// Registers the state gauge and zero-primes every work and disposition
    /// pair of <see cref="LatticeMetrics.EstateDeferredWork"/>. Idempotent;
    /// called from <c>AddLattice</c> so both exist from silo build, and from
    /// every constructor as a backstop.
    /// </summary>
    internal static void EnsureInstrumentsRegistered()
    {
        lock (RegistrationLock)
        {
            if (!_deferredWorkPrimed)
            {
                PrimeDeferredWork();
                _deferredWorkPrimed = true;
            }

            if (_stateGauge is not null)
                return;

            _stateGauge = LatticeMetrics.Meter.CreateObservableGauge(
                LatticeMetrics.EstateLoadSheddingStateGaugeName,
                static () => ObserveStates(),
                unit: "{state}",
                description: "Estate load-shedding state of each storage target that has tripped on this silo (0=normal, 1=shedding, 2=resuming), tagged by target.");
        }
    }

    /// <summary>
    /// Records a zero on <see cref="LatticeMetrics.EstateDeferredWork"/> for
    /// every work kind and disposition, so each series exists - and reads as a
    /// measured zero - before any work is deferred. Spelt out pair by pair so
    /// the priming gate can read every zero; a test walks both enums to prove
    /// no pair is missing.
    /// </summary>
    internal static void PrimeDeferredWork()
    {
        LatticeMetrics.EstateDeferredWork.Add(0, WalGcPassWorkTag, DeferredDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, WalGcPassWorkTag, OverdueDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, WalGcPassWorkTag, ResumedDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, GcReactivationDriveWorkTag, DeferredDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, GcReactivationDriveWorkTag, OverdueDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, GcReactivationDriveWorkTag, ResumedDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, CoverageLagDriveWorkTag, DeferredDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, CoverageLagDriveWorkTag, OverdueDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, CoverageLagDriveWorkTag, ResumedDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, StorageUsagePollWorkTag, DeferredDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, StorageUsagePollWorkTag, OverdueDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, StorageUsagePollWorkTag, ResumedDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, TombstoneCompactionWorkTag, DeferredDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, TombstoneCompactionWorkTag, OverdueDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, TombstoneCompactionWorkTag, ResumedDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, EmptyLeafReclaimWorkTag, DeferredDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, EmptyLeafReclaimWorkTag, OverdueDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, EmptyLeafReclaimWorkTag, ResumedDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, ShardHealingFoldWorkTag, DeferredDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, ShardHealingFoldWorkTag, OverdueDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, ShardHealingFoldWorkTag, ResumedDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, HotShardSplitWorkTag, DeferredDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, HotShardSplitWorkTag, OverdueDispositionTag, LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferredWork.Add(0, HotShardSplitWorkTag, ResumedDispositionTag, LatticeTenantLabel.Platform);
    }

    private static LatticeOptions ReadOptions(IOptionsMonitor<LatticeOptions> options)
    {
        ArgumentNullException.ThrowIfNull(options);
        return options.Get(Options.DefaultName);
    }

    private EstateAdmission AdmitContended(EstateWorkKind kind, ReadOnlySpan<StorageTargetKey> targets, DateTimeOffset? deferredSince)
    {
        var now = _time.GetUtcNow();
        var overdue = deferredSince is { } stamp && now - stamp >= _maxDeferral;

        // Bring every touched target up to date, and decide whether the work
        // could run at all before taking anything.
        var gated = false;
        var blocked = false;
        for (var i = 0; i < targets.Length; i++)
        {
            // A normal target needs no evaluation: one volatile read admits it.
            if (!TryGetDistinctMachine(targets, i, out var machine) || machine.State == EstateLoadState.Normal)
                continue;

            var state = Evaluate(machine, now);
            if (state == EstateLoadState.Normal)
                continue;

            gated = true;
            if (state == EstateLoadState.Shedding && !overdue)
                blocked = true;
        }

        if (!gated)
            return Admitted(kind, deferredSince, now);

        if (blocked)
            return Deferred(kind, targets, deferredSince, now);

        // Take a release slot from every resuming target and, for overdue work,
        // the trickle token of every target that would still defer it - all or
        // nothing, so a refusal on one target returns what the others gave.
        Span<byte> held = targets.Length <= StackTargetLimit ? stackalloc byte[targets.Length] : new byte[targets.Length];
        var deferredWork = deferredSince is not null;
        var ticket = overdue ? Interlocked.Increment(ref _lastTicket) : 0;
        var tokens = 0;
        for (var i = 0; i < targets.Length; i++)
        {
            if (!TryGetDistinctMachine(targets, i, out var machine))
                continue;

            var taken = false;
            var reclaimed = 0L;
            lock (machine)
            {
                switch (machine.State)
                {
                    case EstateLoadState.Normal:
                        taken = true;
                        break;
                    case EstateLoadState.Resuming when machine.TryTakeReleaseSlot(deferredWork):
                        held[i] = HeldReleaseSlot;
                        taken = true;
                        break;
                    default:
                        if (overdue && machine.TryTakeTrickleToken(now, deferredSince!.Value, ticket, out reclaimed))
                        {
                            held[i] = HeldTrickleToken;
                            tokens++;
                            taken = true;
                        }

                        break;
                }
            }

            if (reclaimed != 0)
                Reclaim(machine.Target, reclaimed);

            if (!taken)
            {
                ReturnHeld(targets, held[..i], ticket, deferredWork, deferredSince, now);
                return Deferred(kind, targets, deferredSince, now);
            }
        }

        if (tokens == 0)
            return Admitted(kind, deferredSince, now);

        var tokenTargets = new StorageTargetKey[tokens];
        for (int i = 0, t = 0; i < targets.Length; i++)
        {
            if (held[i] == HeldTrickleToken)
                tokenTargets[t++] = targets[i];
        }

        _tickets[ticket] = tokenTargets;
        RecordRan(kind, EstateDeferralDisposition.Overdue, deferredSince!.Value, now);
        return EstateAdmission.Overdue(deferredSince.Value, this, ticket);
    }

    private EstateAdmission Admitted(EstateWorkKind kind, DateTimeOffset? deferredSince, DateTimeOffset now)
    {
        if (deferredSince is { } since)
            RecordRan(kind, EstateDeferralDisposition.Resumed, since, now);

        return EstateAdmission.Admit(deferredSince);
    }

    private EstateAdmission Deferred(
        EstateWorkKind kind, ReadOnlySpan<StorageTargetKey> targets, DateTimeOffset? deferredSince, DateTimeOffset now)
    {
        if (deferredSince is { } since)
            return EstateAdmission.Defer(since);

        LatticeMetrics.EstateDeferredWork.Add(1, WorkTag(kind), DispositionTag(EstateDeferralDisposition.Deferred), LatticeTenantLabel.Platform);
        for (var i = 0; i < targets.Length; i++)
        {
            if (!TryGetDistinctMachine(targets, i, out var machine) || machine.State == EstateLoadState.Normal)
                continue;

            lock (machine)
            {
                machine.NoteDeferred();
            }
        }

        return EstateAdmission.Defer(NextStamp(now));
    }

    private void ReturnHeld(
        ReadOnlySpan<StorageTargetKey> targets,
        ReadOnlySpan<byte> held,
        long ticket,
        bool deferredWork,
        DateTimeOffset? deferredSince,
        DateTimeOffset now)
    {
        for (var i = 0; i < held.Length; i++)
        {
            if (held[i] == HeldNothing || !_machines.TryGetValue(targets[i], out var machine))
                continue;

            lock (machine)
            {
                if (held[i] == HeldReleaseSlot)
                    machine.ReturnReleaseSlot(deferredWork);
                else
                    machine.ReturnTrickleToken(ticket, (deferredSince!.Value, now));
            }
        }
    }

    private void Reclaim(StorageTargetKey target, long ticket)
    {
        _logger.LogWarning(
            "Estate load shedding reclaimed the trickle token of storage target {Target}: overdue work held it longer than {Lease} without returning it.",
            target.Value,
            _maxDeferral);
        ReleaseTrickleTokens(ticket);
    }

    /// <summary>
    /// Whether <paramref name="targets"/>[<paramref name="index"/>] names a
    /// target not already named earlier in the span, and has a machine. A
    /// target with no machine has never tripped, so it is normal.
    /// </summary>
    private bool TryGetDistinctMachine(ReadOnlySpan<StorageTargetKey> targets, int index, out EstateLoadTargetMachine machine)
    {
        var target = targets[index];
        machine = null!;
        if (target.IsEmpty)
            return false;

        for (var j = 0; j < index; j++)
        {
            if (targets[j] == target)
                return false;
        }

        return _machines.TryGetValue(target, out machine!);
    }

    private EstateLoadState Evaluate(EstateLoadTargetMachine machine, DateTimeOffset now)
    {
        EstateLoadTransition? transition;
        EstateLoadState state;
        lock (machine)
        {
            transition = machine.Evaluate(now);
            Count(transition);
            state = machine.State;
        }

        Publish(transition);
        return state;
    }

    private DateTimeOffset NextStamp(DateTimeOffset now)
    {
        // Strictly increasing per silo, so two items deferred at the same
        // instant still queue for the trickle token as distinct contenders.
        var ticks = now.UtcTicks;
        while (true)
        {
            var last = Volatile.Read(ref _lastStampTicks);
            var next = Math.Max(ticks, last + 1);
            if (Interlocked.CompareExchange(ref _lastStampTicks, next, last) == last)
                return new DateTimeOffset(next, TimeSpan.Zero);
        }
    }

    private void OnWindow()
    {
        if (Volatile.Read(ref _disposed) != 0)
            return;

        try
        {
            Advance();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Estate load governor window evaluation failed; continuing on the next window.");
        }

        try
        {
            if (Volatile.Read(ref _disposed) == 0)
                _timer?.Change(EstateLoadTargetMachine.WindowLength, Timeout.InfiniteTimeSpan);
        }
        catch (ObjectDisposedException)
        {
            // Disposed between the check and the re-arm; nothing to schedule.
        }
    }

    /// <summary>Applies a transition to the silo-wide counts. Called under the machine's lock.</summary>
    private void Count(EstateLoadTransition? transition)
    {
        if (transition is not { } t)
            return;

        if (t.From == EstateLoadState.Normal)
            Interlocked.Increment(ref _nonNormalTargets);
        else if (t.To == EstateLoadState.Normal)
            Interlocked.Decrement(ref _nonNormalTargets);

        if (t.To == EstateLoadState.Shedding)
            Interlocked.Increment(ref _sheddingTargets);
        else if (t.From == EstateLoadState.Shedding)
            Interlocked.Decrement(ref _sheddingTargets);
    }

    /// <summary>Counts and logs a transition. Called outside the machine's lock.</summary>
    private void Publish(EstateLoadTransition? transition)
    {
        if (transition is not { } t)
            return;

        LatticeMetrics.EstateLoadSheddingTransitions.Add(
            1,
            new TagList
            {
                StateTag(t.To),
                CauseTag(t.Cause),
                new KeyValuePair<string, object?>(LatticeMetrics.TagEstateTarget, t.Target.ToString()),
                LatticeTenantLabel.Platform,
            });

        switch (t.To)
        {
            case EstateLoadState.Shedding when t.From == EstateLoadState.Normal:
                _logger.LogWarning(
                    "Estate load shedding started for storage target {Target}: {Cause} ({Evidence}). Background estate work touching it is deferred until it has been clean for {RecoveryWindow}; work deferred for {MaxDeferral} runs one item at a time.",
                    t.Target.Value,
                    t.Cause,
                    t.Evidence ?? string.Empty,
                    _recoveryWindow,
                    _maxDeferral);
                break;
            case EstateLoadState.Shedding:
                _logger.LogWarning(
                    "Estate load shedding resumed for storage target {Target} during its paced release: {Cause} ({Evidence}).",
                    t.Target.Value,
                    t.Cause,
                    t.Evidence ?? string.Empty);
                break;
            case EstateLoadState.Resuming:
                _logger.LogInformation(
                    "Estate load shedding is releasing storage target {Target} after {RecoveryWindow} clean: deferred work resumes in paced batches.",
                    t.Target.Value,
                    _recoveryWindow);
                break;
            default:
                _logger.LogInformation(
                    "Estate load shedding ended for storage target {Target} after {Duration}: {Deferred} work items deferred, {Overdue} run overdue, {Resumed} resumed by the paced release.",
                    t.Target.Value,
                    t.EpisodeDuration,
                    t.Deferred,
                    t.Overdue,
                    t.Resumed);
                break;
        }
    }

    private void RecordRan(EstateWorkKind kind, EstateDeferralDisposition disposition, DateTimeOffset deferredSince, DateTimeOffset now)
    {
        var workTag = WorkTag(kind);
        LatticeMetrics.EstateDeferredWork.Add(1, workTag, DispositionTag(disposition), LatticeTenantLabel.Platform);
        LatticeMetrics.EstateDeferralAge.Record(Math.Max(0d, (now - deferredSince).TotalSeconds), workTag, LatticeTenantLabel.Platform);
    }

    /// <summary>
    /// One measurement per storage target known to any live governor in the
    /// process. Several silos can share a process (an in-process test cluster,
    /// a local host), so every live governor is reported, not only the newest;
    /// a target two of them know is reported once, at the more severe state,
    /// because two measurements for one series in one scrape are a
    /// contradiction no exporter can represent.
    /// </summary>
    private static IEnumerable<Measurement<long>> ObserveStates()
    {
        Dictionary<StorageTargetKey, EstateLoadState>? states = null;
        foreach (var governor in LiveGovernors.Keys)
        {
            foreach (var pair in governor._machines)
            {
                states ??= [];
                var state = pair.Value.State;
                if (!states.TryGetValue(pair.Key, out var known) || Severity(state) > Severity(known))
                    states[pair.Key] = state;
            }
        }

        if (states is null)
            return [];

        var measurements = new Measurement<long>[states.Count];
        var i = 0;
        foreach (var (target, state) in states)
        {
            measurements[i++] = new Measurement<long>(
                (long)state,
                new KeyValuePair<string, object?>(LatticeMetrics.TagEstateTarget, target.ToString()),
                LatticeTenantLabel.Platform);
        }

        return measurements;
    }

    private static int Severity(EstateLoadState state) => state switch
    {
        EstateLoadState.Shedding => 2,
        EstateLoadState.Resuming => 1,
        _ => 0,
    };

    /// <summary>Maps a state onto its pre-allocated <see cref="LatticeMetrics.TagEstateState"/> tag.</summary>
    private static KeyValuePair<string, object?> StateTag(EstateLoadState state) => state switch
    {
        EstateLoadState.Normal => NormalStateTag,
        EstateLoadState.Shedding => SheddingStateTag,
        EstateLoadState.Resuming => ResumingStateTag,
        _ => throw new ArgumentOutOfRangeException(nameof(state), state, null),
    };

    /// <summary>Maps a cause onto its pre-allocated <see cref="LatticeMetrics.TagEstateCause"/> tag.</summary>
    private static KeyValuePair<string, object?> CauseTag(EstateLoadCause cause) => cause switch
    {
        EstateLoadCause.Throttle => ThrottleCauseTag,
        EstateLoadCause.StorageStall => StorageStallCauseTag,
        EstateLoadCause.WalSaturation => WalSaturationCauseTag,
        EstateLoadCause.BackgroundStall => BackgroundStallCauseTag,
        EstateLoadCause.Recovered => RecoveredCauseTag,
        EstateLoadCause.Released => ReleasedCauseTag,
        _ => throw new ArgumentOutOfRangeException(nameof(cause), cause, null),
    };

    /// <summary>Maps a work kind onto its pre-allocated <see cref="LatticeMetrics.TagEstateWork"/> tag.</summary>
    private static KeyValuePair<string, object?> WorkTag(EstateWorkKind kind) => kind switch
    {
        EstateWorkKind.WalGcPass => WalGcPassWorkTag,
        EstateWorkKind.GcReactivationDrive => GcReactivationDriveWorkTag,
        EstateWorkKind.CoverageLagDrive => CoverageLagDriveWorkTag,
        EstateWorkKind.StorageUsagePoll => StorageUsagePollWorkTag,
        EstateWorkKind.TombstoneCompaction => TombstoneCompactionWorkTag,
        EstateWorkKind.EmptyLeafReclaim => EmptyLeafReclaimWorkTag,
        EstateWorkKind.ShardHealingFold => ShardHealingFoldWorkTag,
        EstateWorkKind.HotShardSplit => HotShardSplitWorkTag,
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null),
    };

    /// <summary>Maps a disposition onto its pre-allocated <see cref="LatticeMetrics.TagEstateDisposition"/> tag.</summary>
    private static KeyValuePair<string, object?> DispositionTag(EstateDeferralDisposition disposition) => disposition switch
    {
        EstateDeferralDisposition.Deferred => DeferredDispositionTag,
        EstateDeferralDisposition.Overdue => OverdueDispositionTag,
        EstateDeferralDisposition.Resumed => ResumedDispositionTag,
        _ => throw new ArgumentOutOfRangeException(nameof(disposition), disposition, null),
    };

    /// <summary>
    /// Every governor in the process that has been built and not yet disposed,
    /// which the state gauge reports together. Read by the gauge callback, and
    /// so declared above it.
    /// </summary>
    private static readonly ConcurrentDictionary<EstateLoadGovernor, byte> LiveGovernors = new();

    /// <summary>
    /// The registered state gauge, or <see langword="null"/> before
    /// <see cref="EnsureInstrumentsRegistered"/> has run. Declared last, below
    /// every static field its callback reads.
    /// </summary>
    private static ObservableGauge<long>? _stateGauge;
}
