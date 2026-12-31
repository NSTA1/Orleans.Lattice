using System.Buffers.Binary;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Saga coordinator for atomic multi-key writes. One grain activation
/// per batch, keyed by <c>{treeId}/{operationId}</c>. Stages the whole batch
/// through the tree's batched write path as prepared writes readers cannot
/// see, then records a single commit or abort decision in the tree's
/// transaction registry and broadcasts the matching terminal to every
/// participating shard. Crash recovery is driven by a keepalive reminder
/// registered at saga start and unregistered on completion.
/// <para>
/// An abort issues no per-key rollback writes: the recorded abort decision
/// and the broadcast abort terminals discard the prepared writes, so every
/// key keeps its pre-saga value and readers never observe a partial batch.
/// The pre-saga values read at prepare time feed guard evaluation only.
/// </para>
/// <para>
/// <b>Retention cleanup.</b> After the saga reaches a terminal state
/// (<c>Completed</c>), the grain registers a one-shot retention reminder
/// (<c>atomic-write-retention</c>) configured by
/// <see cref="LatticeOptions.AtomicWriteRetention"/> (default 48h). When the
/// reminder fires, the grain clears its persisted state, unregisters the
/// reminder, and deactivates. This lets a client that re-issues the same
/// <c>operationId</c> within the retention window observe the original
/// outcome (idempotent re-invocation), while guaranteeing that saga state
/// does not leak forever. Set the option to
/// <see cref="Timeout.InfiniteTimeSpan"/> to disable retention cleanup.
/// </para>
/// </summary>
internal sealed partial class AtomicWriteGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    ILogger<AtomicWriteGrain> logger,
    [PersistentState("atomic-write", LatticeOptions.StorageProviderName)]
    IPersistentState<AtomicWriteState> state)
    : TtlGrain<AtomicWriteGrain>(context, reminderRegistry, logger), IAtomicWriteGrain, IGrainBase
{
    private string? _metricTreeId;

    async Task IGrainBase.OnActivateAsync(CancellationToken cancellationToken)
    {
        var key = OperationKey;
        var separator = OperationKeySeparator(key);
        var treeId = separator < 0 ? key : key[..separator];
        _metricTreeId = await GrainContext.ActivationServices
            .GetRequiredService<LatticeOptionsResolver>().ResolveMetricTreeIdAsync(treeId);
    }

    private const string KeepaliveReminderName = "atomic-write-keepalive";

    /// <summary>
    /// The part of an error's text that says the batch was rolled back and will never be written.
    /// <see cref="AtomicActionGrain"/> relies on it (issue #7154), also from a silo of v10.6.0,
    /// so it must not change.
    /// </summary>
    internal const string RolledBackVerdict = " failed and was rolled back: ";

    /// <summary>
    /// The start of the error for a batch no coordinator accepts. It is checked only while the
    /// coordinator has not taken a batch, so it also says that. It must not change, as
    /// <see cref="RolledBackVerdict"/>.
    /// </summary>
    internal const string InvalidBatchVerdict = "Atomic write batch contains ";
    private const string RetentionReminderName = "atomic-write-retention";
    private const int MaxRetriesPerStep = 1;

    /// <summary>Grain-type label carried on a translated state-write fault.</summary>
    private const string StateWriteGrainType = "atomic-write";

    /// <summary>
    /// Set once a saga state write loses an optimistic-concurrency (ETag)
    /// check (issue #3572). The write may have landed, so this activation's
    /// in-memory state and cached ETag can no longer be trusted: it has asked
    /// to deactivate and fails every later call fast, without touching storage,
    /// until a fresh activation reloads the row.
    /// </summary>
    private bool _stateConflicted;

    /// <summary>
    /// Set once this activation has run (or confirmed) the terminal cleanup -
    /// keepalive unregistered, retention armed - so an idempotent re-entry on a
    /// terminal saga does not re-register reminders on every call. A fresh
    /// activation starts clear, which is what lets it re-run the cleanup a
    /// conflicted terminal write skipped (issue #3572).
    /// </summary>
    private bool _terminalRetentionEnsured;

    /// <summary>
    /// Sentinel prefix that marks a shutdown-refused saga in
    /// <see cref="State.AtomicWriteState.FailureMessage"/>: the shape where
    /// the saga's batched <c>SetManyAsync</c> dispatch hit the writer-side
    /// shutdown refusal (<see cref="LatticeOptions.WalDrainBudget"/>, raised
    /// from <c>WalCommitLogWriter.DrainAsync</c>). No current path stamps this
    /// prefix: the shutdown fast-path in <see cref="ExecutePhaseAsync"/> throws
    /// <see cref="LatticeShuttingDownException"/> without persisting, leaving
    /// the saga to resume on the next activation. The prefix is still read - it
    /// skips the terminal broadcast, surfaces
    /// <see cref="LatticeShuttingDownException"/> to the caller, and selects
    /// the <c>shutdown_refused</c> outcome arm on
    /// <see cref="LatticeMetrics.AtomicWriteCompleted"/> - so a failure message
    /// that already carries it keeps its meaning; that arm is a retained
    /// compatibility arm rather than a live producer.
    /// </summary>
    private const string ShutdownRefusedFailurePrefix = "[shutdown-refused] ";

    /// <summary>
    /// Wall-clock budget for stale-routing retries on grain calls that
    /// face a topology change (shard split, online resize, or reshard)
    /// mid-saga. The retry loops in <c>PrepareAsync</c> and
    /// <c>MarkOneShardAsync</c> refresh routing once per
    /// <see cref="StaleShardRoutingException"/> /
    /// <see cref="StaleTreeRoutingException"/> throw and re-issue the
    /// call against the freshly-resolved owner until success or the
    /// deadline elapses. Bounded by wall-clock rather than attempt count
    /// because the worst-case storm under a 4-to-8 reshard or an
    /// online-resize alias swap can generate more sequential map/alias
    /// updates than any reasonable fixed budget - an earlier
    /// 4-attempt budget surfaced
    /// <c>Stale*RoutingException</c> from
    /// <c>ReshardTopologyTests.Continuous_reader_observes_zero_or_all_keys_through_mid_saga_reshard</c>
    /// and <c>ResizeTopologyTests.Continuous_reader_observes_zero_or_all_keys_through_mid_saga_resize</c>
    /// under CI load. The 60-second ceiling matches the chaos-test
    /// driver timeout so a runaway topology storm still terminates with
    /// the original stale-routing throw rather than hanging the saga.
    /// </summary>
    private static readonly TimeSpan StaleRoutingRetryBudget = TimeSpan.FromSeconds(60);

    /// <summary>The pause before a conditional batch reads a leaf again that is still opening.</summary>
    private static readonly TimeSpan OpeningLeafPause = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Maximum wall-clock budget the saga coordinator will spend
    /// parked on
    /// <see cref="IWalSaturationSignal.WaitForHealthyAsync(string, System.Threading.CancellationToken)"/>
    /// before each batched dispatch when the signal reports
    /// <see cref="WalSaturationState.Saturated"/>. Acts as the hard
    /// ceiling on the saga-side quiesce budget; the actual per-call
    /// budget is the minimum of this value and the per-tree
    /// <see cref="LatticeOptions.WalAppendDispatchTimeout"/> so the
    /// saga's quiesce always wins over the writer-side dispatch
    /// deadline. The 30-second ceiling matches the default
    /// <see cref="LatticeOptions.WalAppendDispatchTimeout"/> exactly
    /// so the saga's quiesce gate covers the same wall-clock window
    /// the writer would otherwise spend silently parked at the
    /// admission cap before refusing - if storage recovers within
    /// that window the saga proceeds normally, and if it does not the
    /// saga refuses with <see cref="LatticeSaturatedException"/>
    /// rather than re-dispatching the same RowKeys into a still-
    /// throttled account (which is the single-account 409-Conflict
    /// amplification regime documented in
    /// <c>benchmark/azure-throughput/throughput.md</c> section 32).
    /// </summary>
    private static readonly TimeSpan MaxSagaQuiesceWait = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Sentinel return value from
    /// <see cref="QuiesceOnSaturatedAsync"/> indicating that the
    /// saturation regime persisted past the saga's quiesce budget
    /// AND the host is not shutting down (caller should refuse with
    /// <see cref="LatticeSaturatedException"/> rather than re-
    /// dispatching into a still-saturated account). Distinct from
    /// the other return paths (clean recovery, host shutdown, no
    /// signal registered) so the caller can react surgically.
    /// </summary>
    private enum SagaQuiesceOutcome
    {
        /// <summary>Signal recovered within the budget (or was never
        /// registered, never Saturated, host already shutting down,
        /// caller cancellation observed); caller proceeds.</summary>
        Proceed,
        /// <summary>Budget elapsed with the tree still Saturated;
        /// caller should refuse with <see cref="LatticeSaturatedException"/>.</summary>
        StillSaturated,
        /// <summary>The routing snapshot changed while waiting; the caller
        /// must register the refreshed participants and retry.</summary>
        RoutingChanged,
    }

    /// <summary>
    /// Composite grain key (<c>{treeId}/{operationId}</c>); used for logging.
    /// </summary>
    private string OperationKey => GrainContext.GrainId.Key.ToString()!;

    /// <summary>
    /// The index of the separator between the tree id and the caller-supplied
    /// operation id in a <c>{treeId}/{operationId}</c> composite grain key, or
    /// <c>-1</c> when the key carries no separator.
    /// </summary>
    /// <remarks>
    /// The boundary is the <b>last</b> separator, never the first: a
    /// tenant-composed tree id is itself segmented
    /// (<c>t/{tenantId}/{name}</c>), so splitting on the first separator lands
    /// inside the tree id and yields a plausible-but-wrong operation id (for
    /// <c>t/acme/orders/op-123</c> it would return <c>acme/orders/op-123</c>).
    /// An operation id never contains a separator, so the last one is always the
    /// boundary. The shared <c>LatticeTenantTrees</c> helpers parse a tree id
    /// rather than this composite, so they do not apply here.
    /// </remarks>
    /// <param name="key">The composite grain key to split.</param>
    /// <returns>The index of the tree-id / operation-id separator.</returns>
    private static int OperationKeySeparator(string key) => key.LastIndexOf('/');

    /// <summary>
    /// The caller-supplied idempotency key portion of <see cref="OperationKey"/>
    /// (the segment after the last <c>/</c> separator), used to attribute a
    /// key-set-mismatch rejection without leaking the internal composite key
    /// shape into the caller-facing message.
    /// </summary>
    private string OperationIdOnly
    {
        get
        {
            var key = OperationKey;
            var idx = OperationKeySeparator(key);
            return idx < 0 || idx == key.Length - 1 ? key : key[(idx + 1)..];
        }
    }

    /// <inheritdoc />
    protected override string TtlReminderName => RetentionReminderName;

    /// <inheritdoc />
    protected override TimeSpan ResolveTtl()
    {
        var treeId = state.State.TreeId;
        var options = string.IsNullOrEmpty(treeId)
            ? optionsMonitor.CurrentValue
            : optionsMonitor.Get(treeId);
        return options.AtomicWriteRetention;
    }

    /// <inheritdoc />
    protected override async Task OnTtlExpiredAsync()
    {
        Logger.LogInformation(
            "Atomic-write saga {OperationKey}: retention window expired; clearing state.",
            OperationKey);
        await GrainStateWriteFaults.ClearRecoveringConflictAsync(
            state,
            static s => s.Phase is AtomicWritePhase.Completed or AtomicWritePhase.PreconditionFailed);
    }

    /// <inheritdoc />
    protected override async Task OnOtherReminderAsync(string reminderName, TickStatus status)
    {
        if (reminderName != KeepaliveReminderName) return;

        // A conflicted activation's in-memory state may disagree with storage
        // and its deactivation is already pending; the next tick lands on a
        // fresh activation that reloads the row (issue #3572).
        if (_stateConflicted) return;

        switch (state.State.Phase)
        {
            case AtomicWritePhase.Prepare:
            case AtomicWritePhase.Execute:
            case AtomicWritePhase.Compensate:
                // A resume this late is past the deadline of the caller that
                // last entered the saga, so an undecided saga is rolled back
                // here rather than committed (RollBackUndecidedIfCallerGoneAsync).
                try
                {
                    await RunSagaAsync();
                }
                catch (Exception ex)
                {
                    Logger.LogWarning(ex,
                        "Atomic-write saga {OperationKey} failed on reminder-driven resume.",
                        OperationKey);
                }
                break;
            case AtomicWritePhase.Prepared:
                // Cross-tree prepare-and-pause: the saga is parked waiting for
                // the coordinator's FinalizeAsync call, which the coordinator's
                // own durable reminder drives. Re-running RunSagaAsync would
                // simply re-park, so the tick only checks whether that call can
                // still come (issue #2304).
                await FinalizeIfCoordinatorGoneAsync();
                break;
            case AtomicWritePhase.Completed:
            case AtomicWritePhase.PreconditionFailed:
                // A terminal write that landed but reported a conflict (issue
                // #3572), or a crash between the terminal persist and its
                // cleanup, leaves the keepalive registered and retention unarmed.
                // Arm retention idempotently so the row is eventually cleared.
                await EnsureTerminalRetentionAsync();
                this.DeactivateOnIdle();
                break;
            case AtomicWritePhase.NotStarted:
                await UnregisterKeepaliveAsync();
                this.DeactivateOnIdle();
                break;
        }
    }

    /// <summary>
    /// Finalizes a parked cross-tree sub-saga as aborted when its coordinator
    /// has completed (or its state has been cleared) without finalizing it
    /// (issue #2304). The coordinator completes only after every participant
    /// that voted <see cref="CrossTreePrepareVote.Prepared"/> has been
    /// finalized, so a sub-saga still parked by then did not vote Prepared in
    /// the decided round - it parked after its failed vote, or after a deadline
    /// abort - and a commit needs every Prepared vote, so the decision was an
    /// abort. A coordinator that reports a commit is left alone, and so is one
    /// still in flight: it will finalize this sub-saga itself. A failed check
    /// is logged and retried on the next tick.
    /// </summary>
    private async Task FinalizeIfCoordinatorGoneAsync()
    {
        if (state.State.ExternalAuthorityKey is not { } coordinatorKey)
        {
            return;
        }

        try
        {
            var coordinator = grainFactory.GetGrain<ILatticeCrossTreeTxGrain>(coordinatorKey);
            if (!await coordinator.IsCompleteAsync()
                || await coordinator.GetDecisionAsync() == TxStatus.Committed)
            {
                return;
            }

            Logger.LogInformation(
                "Cross-tree sub-saga {OperationKey}: its coordinator completed without finalizing it; aborting.",
                OperationKey);
            await RecordTerminalDecisionAsync(committed: false);
            await BroadcastTerminalsAsync(committed: false);
            await CompleteSagaAsync(success: false);
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Cross-tree sub-saga {OperationKey} could not check its coordinator; will retry.",
                OperationKey);
        }
    }

    /// <summary>
    /// Builds the caller-facing rejection for a caller-supplied idempotency key
    /// re-submitted with a different key set. The message is self-contained and
    /// leaks no internal composite-key shape; the offending
    /// <see cref="OperationIdOnly"/> rides on the typed exception for
    /// diagnostics.
    /// </summary>
    private LatticeIdempotencyKeyMismatchException KeySetMismatch() =>
        new(
            "This atomic-write operationId was already submitted with a different set of keys. "
            + "Reusing a caller-supplied operationId requires the exact same set of keys "
            + "(their order and values may differ). Resubmit the original keys, or use a new operationId.",
            OperationIdOnly);

    /// <inheritdoc />
    public async Task ExecuteAsync(string treeId, List<KeyValuePair<string, byte[]>> entries, List<bool>? entryDeletes = null)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(entries);

        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            GrainContext.ActivationServices, treeId, LatticeOperation.AtomicWrite);
        ThrowIfStateConflicted();

        // Empty batch: fast success, no saga work, no reminder needed.
        if (entries.Count == 0) return;

#if LATTICE_DIAG
        var swExec = System.Diagnostics.Stopwatch.StartNew();
        DiagSink.Write($"[DIAG saga-execute-enter] op={OperationKey} tree={treeId} entriesCount={entries.Count} phase={state.State.Phase}");
        try
        {
#endif

        // Caller-supplied idempotency keys: if the same operationId is
        // re-submitted with a different key set, reject it rather than
        // silently replaying the original persisted entries. Only
        // meaningful when a prior call has already seeded the fingerprint;
        // null fingerprint (legacy state or fresh saga) skips the check
        // and proceeds through the normal path below.
        if (state.State.Phase != AtomicWritePhase.NotStarted
            && state.State.KeyFingerprint is { } persistedFingerprint)
        {
            var incomingFingerprint = ComputeKeyFingerprint(entries);
            if (!CryptographicOperations.FixedTimeEquals(persistedFingerprint, incomingFingerprint))
            {
                throw KeySetMismatch();
            }
        }

        // Idempotent re-entry: if a prior call has already completed this saga,
        // the client simply sees success again.
        if (state.State.Phase == AtomicWritePhase.Completed)
        {
            await EnsureTerminalRetentionAsync();
            await TryThrowFailureAsync();
            return;
        }

        AdoptCallerDecisionDeadline();

        // Fresh saga - validate inputs, register the keepalive reminder first
        // (so a crash mid-Prepare still has a reminder-driven recovery path),
        // and then capture pre-saga state.
        if (state.State.Phase == AtomicWritePhase.NotStarted)
        {
            ValidateInputs(entries, entryDeletes);
            // Registry row-size admission gate: refuses a new saga before it
            // mutates, persists, or touches anything, so a refusal leaves the
            // saga NotStarted and a retry starts cleanly.
            await EnsureTxRegistryAdmissionAsync(treeId);
            // Capture the per-entry delete (tombstone) channel once, before
            // Prepare, so a reminder-driven replay reuses it verbatim. Stored
            // only when at least one entry is a delete; an all-upsert batch
            // leaves the slot null and every entry stages as a value write.
            state.State.EntryDeletes = entryDeletes is not null && entryDeletes.Exists(static d => d)
                ? entryDeletes
                : null;
#if LATTICE_DIAG
            var swRegKa = System.Diagnostics.Stopwatch.StartNew();
            DiagSink.Write($"[DIAG saga-register-keepalive-enter] op={OperationKey} tree={treeId}");
#endif
            await RegisterKeepaliveAsync();
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG saga-register-keepalive-exit] op={OperationKey} tree={treeId} elapsedMs={swRegKa.Elapsed.TotalMilliseconds:F0}");
            var swPrep = System.Diagnostics.Stopwatch.StartNew();
            DiagSink.Write($"[DIAG saga-prepare-enter] op={OperationKey} tree={treeId} entriesCount={entries.Count}");
#endif
            await PrepareAsync(treeId, entries);
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG saga-prepare-exit] op={OperationKey} tree={treeId} elapsedMs={swPrep.Elapsed.TotalMilliseconds:F0} phase={state.State.Phase}");
#endif
        }

        try
        {
            await RunSagaAsync();
        }
        catch (Exception undelivered) when (
            state.State.DecideByUtcTicks == LatticeSagaDecisionDeadlineContext.OnlyTheVerdict
            && state.State.Phase is AtomicWritePhase.Execute or AtomicWritePhase.Compensate
            && !_stateConflicted)
        {
            await AnswerWithStoredDecisionAsync(undelivered);
        }
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG saga-execute-exit] op={OperationKey} tree={treeId} entriesCount={entries.Count} elapsedMs={swExec.Elapsed.TotalMilliseconds:F0} phase={state.State.Phase}");
        }
        catch (Exception ex)
        {
            DiagSink.Write($"[DIAG saga-execute-throw] op={OperationKey} tree={treeId} entriesCount={entries.Count} elapsedMs={swExec.Elapsed.TotalMilliseconds:F0} phase={state.State.Phase} ex={ex.GetType().Name} msg={ex.Message.Replace(System.Environment.NewLine, " | ")}");
            throw;
        }
#endif
    }

    /// <summary>
    /// Answers a caller that only asks for the verdict when the saga could not finish, as on a
    /// deleted tree, whose shards refuse to be told of the decision (issue #7154). Returns if the
    /// commit is stored, throws the <see cref="RolledBackVerdict"/> if the abort is, and otherwise
    /// throws <paramref name="undelivered"/>, which is no verdict.
    /// <para>
    /// The stored abort alone would not do: once forgotten, it no longer keeps a commit out. The
    /// saga's own stored <see cref="AtomicWritePhase.Compensate"/> does. It is left only for
    /// <see cref="AtomicWritePhase.Completed"/> with its failure, so no later call, reminder or
    /// recovery of the tree can commit the batch, and its row stays until every shard was told.
    /// </para>
    /// </summary>
    private async Task AnswerWithStoredDecisionAsync(Exception undelivered)
    {
        var txid = state.State.TransactionId;
        var decision = txid == Guid.Empty
            ? TxStatus.InFlight
            : await RegistryFor(state.State.TreeId, txid).GetRecordedStatusAsync(txid);

        if (decision == TxStatus.Committed)
        {
            Logger.LogInformation(undelivered,
                "Atomic-write saga {OperationKey}: answered that the batch is committed, although not every shard could be told yet.",
                OperationKey);
            return;
        }

        if (decision == TxStatus.Aborted && state.State.Phase == AtomicWritePhase.Compensate)
        {
            throw new InvalidOperationException(
                $"Atomic write saga for tree '{state.State.TreeId}'{RolledBackVerdict}{state.State.FailureMessage ?? "unknown failure"}",
                undelivered);
        }

        System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(undelivered);
    }

    /// <inheritdoc />
    public Task<bool> IsCompleteAsync() =>
        Task.FromResult(
            state.State.Phase == AtomicWritePhase.NotStarted ||
            state.State.Phase == AtomicWritePhase.Completed ||
            state.State.Phase == AtomicWritePhase.PreconditionFailed);

    /// <inheritdoc />
    public async Task<AtomicWriteOutcome> ExecuteGuardedAsync(
        string treeId,
        List<KeyValuePair<string, byte[]>> entries,
        LatticePredicateNode predicate)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(entries);

        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            GrainContext.ActivationServices, treeId, LatticeOperation.AtomicWrite);
        ThrowIfStateConflicted();

        // Empty batch: vacuously all-match, nothing to write, commit outcome.
        if (entries.Count == 0) return AtomicWriteOutcome.Committed;

        // Caller-supplied idempotency keys: reject a re-submit whose key set
        // differs from the original, mirroring ExecuteAsync.
        if (state.State.Phase != AtomicWritePhase.NotStarted
            && state.State.KeyFingerprint is { } persistedFingerprint)
        {
            var incomingFingerprint = ComputeKeyFingerprint(entries);
            if (!CryptographicOperations.FixedTimeEquals(persistedFingerprint, incomingFingerprint))
            {
                throw KeySetMismatch();
            }
        }

        // Memoized terminal re-entry: a guard that already rejected the batch
        // returns its outcome without re-evaluating the (pure) predicate
        // against possibly-moved data.
        if (state.State.Phase == AtomicWritePhase.PreconditionFailed)
        {
            await EnsureTerminalRetentionAsync();
            return AtomicWriteOutcome.PreconditionFailed;
        }

        // A completed saga reports success again; a saga that completed via
        // compensation after a genuine write failure rethrows through the
        // existing failure path.
        if (state.State.Phase == AtomicWritePhase.Completed)
        {
            await EnsureTerminalRetentionAsync();
            await TryThrowFailureAsync();
            return AtomicWriteOutcome.Committed;
        }

        AdoptCallerDecisionDeadline();

        if (state.State.Phase == AtomicWritePhase.NotStarted)
        {
            ValidateInputs(entries);
            await EnsureTxRegistryAdmissionAsync(treeId);
            // Capture the guard before Prepare so a reminder-driven Prepare
            // replay re-applies the identical predicate.
            state.State.Guard = predicate;
            await RegisterKeepaliveAsync();
            await PrepareAsync(treeId, entries);
        }

        await RunSagaAsync();

        return state.State.Phase == AtomicWritePhase.PreconditionFailed
            ? AtomicWriteOutcome.PreconditionFailed
            : AtomicWriteOutcome.Committed;
    }

    /// <inheritdoc />
    public async Task<CrossTreePrepareVote> PrepareForCoordinatorAsync(
        string treeId,
        List<KeyValuePair<string, byte[]>> entries,
        LatticePredicateNode? predicate,
        string coordinatorKey,
        IReadOnlyList<string> participants,
        List<byte[]?>? entryDeltas = null,
        List<bool>? entryDeletes = null)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(entries);
        ArgumentException.ThrowIfNullOrEmpty(coordinatorKey);
        ArgumentNullException.ThrowIfNull(participants);

        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            GrainContext.ActivationServices, treeId, LatticeOperation.AtomicWrite);
        ThrowIfStateConflicted();

        // Empty batch: vacuously prepared, nothing to stage.
        if (entries.Count == 0) return CrossTreePrepareVote.Prepared;

        // Key-set stability across re-submits (mirrors ExecuteAsync): a
        // re-attaching coordinator must present the identical key set.
        if (state.State.Phase != AtomicWritePhase.NotStarted
            && state.State.KeyFingerprint is { } persistedFingerprint)
        {
            var incomingFingerprint = ComputeKeyFingerprint(entries);
            if (!CryptographicOperations.FixedTimeEquals(persistedFingerprint, incomingFingerprint))
            {
                throw KeySetMismatch();
            }
        }

        // Idempotent re-entry on a sub-saga that already reached a vote-bearing
        // state - a coordinator retry (its own crash-recovery) re-dispatches
        // prepare to every participant and must observe the original vote.
        switch (state.State.Phase)
        {
            case AtomicWritePhase.Prepared:
                return CrossTreePrepareVote.Prepared;
            case AtomicWritePhase.PreconditionFailed:
                await EnsureTerminalRetentionAsync();
                return CrossTreePrepareVote.PreconditionFailed;
            case AtomicWritePhase.Completed:
                // Already finalized under coordinator drive; report the
                // terminal shape so a re-attaching coordinator can re-finalize
                // idempotently (a committed/aborted finalize is a no-op).
                await EnsureTerminalRetentionAsync();
                return state.State.FailureMessage is not null
                    ? CrossTreePrepareVote.Failed
                    : CrossTreePrepareVote.Prepared;
        }

        if (state.State.Phase == AtomicWritePhase.NotStarted)
        {
            ValidateInputs(entries, entryDeletes);
            await EnsureTxRegistryAdmissionAsync(treeId);
            // Capture the guard and the coordinator key before Prepare so a
            // reminder-driven Prepare replay re-applies the identical guard and
            // re-parks against the same coordinator.
            state.State.Guard = predicate;
            state.State.ExternalAuthorityKey = coordinatorKey;
            state.State.CrossTreeParticipants = participants.Count > 0 ? participants : null;
            // Capture the per-entry author-delta carry (flag-CRDT membership
            // rows) once, before Prepare, so a reminder-driven replay reuses
            // the persisted, already-minted deltas verbatim and never re-mints.
            // Stored only when at least one entry carried a delta; a value-only
            // batch leaves the slot null and every entry falls back to the
            // saga-wide delta carry.
            state.State.EntryDeltas = entryDeltas is not null && entryDeltas.Exists(static d => d is not null)
                ? entryDeltas
                : null;
            state.State.ChangeKinds = state.State.EntryDeltas is null ? null : LatticeStagedKindContext.Current;
            // Capture the per-entry delete (tombstone) channel once, before
            // Prepare, mirroring the EntryDeltas capture. Stored only when at
            // least one entry is a delete; an all-upsert slice leaves it null.
            state.State.EntryDeletes = entryDeletes is not null && entryDeletes.Exists(static d => d)
                ? entryDeletes
                : null;
            await RegisterKeepaliveAsync();
            await PrepareAsync(treeId, entries);
        }

        try
        {
            await RunSagaAsync();
        }
        catch (CrossTreeParkRetryException)
        {
            // Parking (registry delegation + paused-phase persist) is a
            // RETRYABLE step, not a saga failure: every prepared write is still
            // staged and the phase was reverted to Execute on a persist failure.
            // Propagate so the coordinator keeps the transaction Preparing and
            // retries the whole prepare phase on its next tick; this still-staged
            // sub-saga then re-parks cleanly and votes Prepared. Voting Failed
            // here would spuriously abort the entire cross-tree saga over a
            // transient blip AND strand this sub-saga parked forever.
            throw;
        }
        catch (Exception ex) when (GrainStateWriteFaults.IsTranslatedConflict(ex))
        {
            // A state write lost an ETag check (issue #3572). The write may
            // have landed, and this activation has deactivated so the next call
            // reloads what is durable. Nothing was compensated, so this is NOT a
            // failed prepare: voting Failed would abort the cross-tree saga
            // while this sub-saga might still park Prepared on its next attempt,
            // stranding it outside the coordinator's finalize fan-out, which
            // only reaches Prepared voters. Propagate so the coordinator stays
            // Preparing and re-dispatches prepare to a fresh activation.
            throw;
        }
        catch (Exception ex)
        {
            // A genuine staging failure self-compensated through RunSagaAsync's
            // Compensate path (which records the per-tree abort, drops the
            // staged buckets, and rethrows). The sub-saga is terminal-failed
            // with nothing visible; vote Failed so the coordinator aborts the
            // remaining participants.
            Logger.LogWarning(ex,
                "Cross-tree sub-saga {OperationKey} failed during prepare; voting Failed.",
                OperationKey);
            return CrossTreePrepareVote.Failed;
        }

        return state.State.Phase switch
        {
            AtomicWritePhase.Prepared => CrossTreePrepareVote.Prepared,
            AtomicWritePhase.PreconditionFailed => CrossTreePrepareVote.PreconditionFailed,
            _ => CrossTreePrepareVote.Failed,
        };
    }

    /// <inheritdoc />
    public async Task RecordCrossTreeDecisionStampsAsync(
        IReadOnlyDictionary<string, long> stamps, IReadOnlyDictionary<string, long>? sequences = null)
    {
        ArgumentNullException.ThrowIfNull(stamps);
        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            GrainContext.ActivationServices, state.State.TreeId ?? string.Empty, LatticeOperation.AtomicWrite);
        var txid = state.State.TransactionId;
        if (txid == Guid.Empty || string.IsNullOrEmpty(state.State.TreeId))
        {
            return;
        }

        var registry = RegistryFor(state.State.TreeId, txid);
        await TxRegistryWriteRetry.RunAsync(
            (registry, txid, stamps, sequences),
            static s => s.registry.RecordCrossTreeDecisionStampsAsync(s.txid, s.stamps, s.sequences));
    }

    /// <inheritdoc />
    public async Task FinalizeAsync(bool commit)
    {
        LatticeInternalOriginContext.EnsureInternalGrainOrigin(
            GrainContext.ActivationServices, state.State.TreeId ?? string.Empty, LatticeOperation.AtomicWrite);
        ThrowIfStateConflicted();

        // Only a parked (Prepared) sub-saga can be finalized. Any other phase is
        // a no-op: NotStarted / PreconditionFailed / Completed are already
        // terminal or never staged; Prepare / Execute / Compensate mean the
        // park has not happened yet (the coordinator retries finalize on its
        // next reminder tick once the participant has voted).
        if (state.State.Phase != AtomicWritePhase.Prepared)
        {
            if (state.State.Phase is AtomicWritePhase.Completed or AtomicWritePhase.PreconditionFailed)
            {
                await EnsureTerminalRetentionAsync();
            }

            return;
        }

        // Mirror the single-tree terminal tail: record the per-tree decision
        // first (which also clears the registry's delegation entry so readers
        // resolve locally from here on), then fan out the per-leaf terminals,
        // then complete. Each step is idempotent so a coordinator crash between
        // any two of them is recovered by a re-issued FinalizeAsync.
        await RecordTerminalDecisionAsync(committed: commit);
        await BroadcastTerminalsAsync(committed: commit);
        await CompleteSagaAsync(success: commit);
    }

    /// <summary>
    /// Parks a fully-staged cross-tree sub-saga in
    /// <see cref="AtomicWritePhase.Prepared"/>: registers the per-tree registry
    /// to delegate this saga's txid to the coordinator
    /// (<paramref name="coordinatorKey"/>) so leaf readers resolve the staged
    /// writes against the coordinator's single global decision, then persists
    /// the paused phase. Idempotent under reminder-driven re-entry; a persist
    /// failure reverts the in-memory phase so the saga re-parks on retry.
    /// </summary>
    private async Task ParkPreparedAsync(string coordinatorKey)
    {
        try
        {
            var txid = state.State.TransactionId;
            if (txid != Guid.Empty)
            {
                var registry = RegistryFor(state.State.TreeId, txid);

                // The membership precedes the delegation, and so every terminal
                // of the saga, and lives as long as its decision (#4683). Only
                // replication reads it, so a host without replication skips it
                // and keeps the registry's admission budget for tombstones (#5073).
                if (state.State.CrossTreeParticipants is { Count: > 0 } participants && IsReplicationEnabled())
                {
                    await TxRegistryWriteRetry.RunAsync(
                        (registry, txid, coordinatorKey, participants),
                        static s => s.registry.RecordCrossTreeMembershipAsync(s.txid, s.coordinatorKey, s.participants));
                }

                await TxRegistryWriteRetry.RunAsync(
                    (registry, txid, coordinatorKey),
                    static s => s.registry.RegisterExternalDecisionAuthorityAsync(s.txid, s.coordinatorKey));
            }

            var prevPhase = state.State.Phase;
            state.State.Phase = AtomicWritePhase.Prepared;
            try
            {
                await WriteSagaStateAsync("prepared");
            }
            catch
            {
                state.State.Phase = prevPhase;
                throw;
            }
        }
        catch (TxDecisionGateRefusedException fenced) when (fenced.Refusal == TxDecisionGateRefusal.RegistrationFenced)
        {
            // Issue #4485: a backup set's fence refused the delegation. Not a
            // retryable park blip - RunSagaAsync rolls this sub-saga back so it
            // votes Failed. Nothing was persisted (the registration precedes the
            // paused-phase write), so there is nothing to revert.
            throw;
        }
        catch (LatticeStateWriteFailedException conflict) when (conflict.Conflict)
        {
            // The paused-phase persist lost an ETag check (issue #3572): this
            // activation has already deactivated itself, so propagate the
            // conflict unchanged. It is just as retryable as a park blip, and
            // keeping its type lets callers recognise it.
            throw;
        }
        catch (Exception ex)
        {
            // Both the registry delegation and the paused-phase persist are
            // retryable: the prepared writes remain staged and the phase is
            // reverted to Execute on failure. Surface a distinct retryable
            // signal so PrepareForCoordinatorAsync propagates it (coordinator
            // stays Preparing and retries) rather than misreporting a transient
            // park blip as a Failed vote.
            throw new CrossTreeParkRetryException(ex);
        }
    }

    /// <summary>
    /// Validates the batch: no duplicate keys, no null keys, and a non-null
    /// value for every upsert entry. A delete entry (its slot in
    /// <paramref name="entryDeletes"/> is <see langword="true"/>) may carry a
    /// null or empty value buffer because the leaf builds a tombstone rather
    /// than reading the value.
    /// </summary>
    private static void ValidateInputs(List<KeyValuePair<string, byte[]>> entries, List<bool>? entryDeletes = null)
    {
        var seen = new HashSet<string>(entries.Count, StringComparer.Ordinal);
        for (var i = 0; i < entries.Count; i++)
        {
            var entry = entries[i];
            var isDelete = entryDeletes is not null && i < entryDeletes.Count && entryDeletes[i];
            if (entry.Key is null)
                throw new ArgumentException($"{InvalidBatchVerdict}a null key.", nameof(entries));
            if (!isDelete && entry.Value is null)
                throw new ArgumentException(
                    $"{InvalidBatchVerdict}a null value for key '{entry.Key}'.", nameof(entries));
            if (!seen.Add(entry.Key))
                throw new ArgumentException(
                    $"{InvalidBatchVerdict}duplicate key '{entry.Key}'.", nameof(entries));
        }
    }

    /// <summary>
    /// Computes a SHA-256 fingerprint over the batch's sorted key set plus
    /// its entry count. Reordering the same keys produces the same
    /// fingerprint; changing any key (or the count) changes it. Values
    /// are not hashed - a caller retrying the same logical operation with
    /// slightly-different serialized payloads for the same keys is treated
    /// as an idempotent retry, not a mismatch.
    /// </summary>
    internal static byte[] ComputeKeyFingerprint(List<KeyValuePair<string, byte[]>> entries)
    {
        // The sorted key set is pure scratch: it is read once by the hash
        // append below and discarded on return, so it never escapes and can be
        // rented instead of allocated. Prepare runs on the saga write path, so
        // this removes one transient array per prepared batch. Sorting in place
        // through the span keeps the order byte-identical to Array.Sort over
        // the same comparison. Only the written prefix is cleared on return,
        // because the rented array is at least the requested length and
        // clearing the whole of it would null out past what was used - and the
        // prefix must be cleared, because the entries are string references the
        // pool would otherwise keep alive.
        var count = entries.Count;
        var rented = System.Buffers.ArrayPool<string>.Shared.Rent(count);
        try
        {
            for (var i = 0; i < count; i++) rented[i] = entries[i].Key;
            var sortedKeys = rented.AsSpan(0, count);
            sortedKeys.Sort(OrdinalStringOrder.Comparison);

            return ComputeKeyFingerprintCore(sortedKeys);
        }
        finally
        {
            Array.Clear(rented, 0, count);
            System.Buffers.ArrayPool<string>.Shared.Return(rented);
        }
    }

    /// <summary>
    /// Hashes an already-sorted key set. Internal so the microbenchmark host's
    /// verbatim fingerprint baseline hashes through the same untouched core,
    /// leaving the rented-versus-allocated key window as the only difference.
    /// </summary>
    internal static byte[] ComputeKeyFingerprintCore(ReadOnlySpan<string> sortedKeys)
    {
        using var sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        Span<byte> lenBuf = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(lenBuf, sortedKeys.Length);
        sha.AppendData(lenBuf);

        // Per-key UTF-8 encoding scratch buffer. A single stackalloc is
        // hoisted out of the loop (CA2014: stackalloc inside a loop risks
        // unbounded stack growth on a long input). The buffer is reused
        // across every key whose worst-case UTF-8 length fits in the
        // 256-byte bound; pathologically long keys fall back to an
        // ArrayPool rental for that single iteration. The previous shape
        // (`Encoding.UTF8.GetBytes(key)` per key) allocated a fresh
        // transient byte[] per key, which dominated the saga prepare
        // allocation profile at 1.8% of total bytes (213 KB / op at
        // batch=16, concurrency=64) before this change.
        const int StackScratchBytes = 256;
        Span<byte> stackScratch = stackalloc byte[StackScratchBytes];
        foreach (var key in sortedKeys)
        {
            var maxBytes = Encoding.UTF8.GetMaxByteCount(key.Length);
            byte[]? rented = null;
            Span<byte> scratch = maxBytes <= StackScratchBytes
                ? stackScratch[..maxBytes]
                : (rented = System.Buffers.ArrayPool<byte>.Shared.Rent(maxBytes)).AsSpan(0, maxBytes);
            try
            {
                var written = Encoding.UTF8.GetBytes(key, scratch);
                BinaryPrimitives.WriteInt32LittleEndian(lenBuf, written);
                sha.AppendData(lenBuf);
                sha.AppendData(scratch[..written]);
            }
            finally
            {
                if (rented is not null)
                    System.Buffers.ArrayPool<byte>.Shared.Return(rented);
            }
        }
        return sha.GetHashAndReset();
    }

    /// <summary>
    /// Records the saga's touched-shard set and, for a guarded saga only,
    /// captures pre-saga values for every key through the batched
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetRawEntriesAsync"/>
    /// (one call per touched shard), recording each key's value, expiry,
    /// origin and version vector. Already-expired and tombstoned entries are
    /// treated as absent (matching public read semantics). The captured values
    /// feed the guard evaluation of a guarded atomic batch: a non-matching key,
    /// or one with no live pre-saga value, fails the whole batch before any
    /// write. No compensation path reads them - an abort drops the prepared
    /// writes rather than restoring pre-values - so an unguarded saga skips the
    /// capture and persists no pre-values.
    /// <para>
    /// Routing is resolved once via the public <see cref="Orleans.Lattice.ILattice.GetRoutingAsync(System.Threading.CancellationToken)"/>
    /// hook (which returns routing metadata only, no CRDT internals) and the
    /// saga then addresses <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain"/> directly. This keeps
    /// the raw <see cref="LwwEntry"/> traffic on guarded internal grain
    /// interfaces - it never crosses the public <see cref="ILattice"/> surface.
    /// A <see cref="StaleShardRoutingException"/> or
    /// <see cref="StaleTreeRoutingException"/> from a topology change forces a
    /// routing refresh and a retry (re-bucketing the affected keys onto their
    /// new owners), bounded by <see cref="StaleRoutingRetryBudget"/>.
    /// </para>
    /// </summary>
    private async Task PrepareAsync(string treeId, List<KeyValuePair<string, byte[]>> entries)
    {
        // Class B snapshot/restore: PrepareAsync mutates ~15 fields in place
        // before the terminal persist. A failure on that persist must revert
        // EVERY mutated field so the ExecuteAsync L168 NotStarted-only Prepare
        // branch re-runs PrepareAsync on retry from the same activation. The
        // standard pattern (capture previous values, try persist, catch
        // restore) is applied around the L393 WriteStateAsync.
        var prevPhase = state.State.Phase;
        var prevTreeId = state.State.TreeId;
        var prevEntries = state.State.Entries;
        var prevPreValues = state.State.PreValues;
        var prevNextIndex = state.State.NextIndex;
        var prevRetriesOnCurrentStep = state.State.RetriesOnCurrentStep;
        var prevFailureMessage = state.State.FailureMessage;
        var prevKeyFingerprint = state.State.KeyFingerprint;
        var prevTransactionId = state.State.TransactionId;
        var prevDelta = state.State.Delta;
        var prevVectorClock = state.State.VectorClock;
        var prevAtomicBatchSize = state.State.AtomicBatchSize;
        var prevSagaStartedAtTicks = state.State.SagaStartedAtTicks;
        var prevTouchedShards = state.State.TouchedShards;
        var prevBoundPhysicalTreeId = state.State.BoundPhysicalTreeId;
        var prevRoutingEpoch = state.State.RoutingEpoch;
        var prevWalPartitions = state.State.WalPartitions;

        state.State.Phase = AtomicWritePhase.Prepare;
        state.State.TreeId = treeId;
        state.State.Entries = entries;
        state.State.PreValues = [];
        state.State.NextIndex = 0;
        state.State.RetriesOnCurrentStep = 0;
        state.State.FailureMessage = null;
        state.State.KeyFingerprint ??= ComputeKeyFingerprint(entries);
        if (state.State.TransactionId == Guid.Empty)
        {
            // Adopt the id admission was granted under, so the saga registers
            // with the shard that admitted it (issue #3501).
            state.State.TransactionId = admittedTransactionId != Guid.Empty
                ? admittedTransactionId
                : TxRegistryRouting.MintTransactionId(TxRegistryRouting.ResolveShardCount(optionsMonitor));
        }

        // Capture caller's ambient author-delta carry once, on the first
        // Prepare. On a reminder-driven replay (no caller context) the
        // persisted field is reused verbatim, mirroring the
        // KeyFingerprint / TransactionId capture-once pattern.
        if (state.State.Delta is null)
        {
            var deltaCarry = LatticeDeltaContext.Current;
            if (deltaCarry is not null)
            {
                state.State.Delta = deltaCarry;
            }
        }

        // Capture caller's ambient vector-clock frontier once, on the
        // first Prepare. On a reminder-driven replay (no caller
        // context) the persisted value is reused verbatim, mirroring
        // the KeyFingerprint / TransactionId / Delta capture-once
        // pattern. The guard exists for symmetry with the parallel
        // capture blocks; a persisted-null value is observably
        // indistinguishable from "never captured" because reminder
        // re-entry has no ambient context either.
        if (state.State.VectorClock is null)
        {
            state.State.VectorClock = LatticeVectorClockContext.Current;
        }

        // Capture batch size once, on the first Prepare, from the
        // submitted entries' Count. The Count is the canonical sibling
        // count a remote receiver reads back off
        // LatticeMutation.AtomicBatchSize to detect when every entry
        // of a batch has arrived at its receiver-side staging buffer.
        // Capture-once mirrors the surrounding KeyFingerprint /
        // TransactionId / DeltaKind / VectorClock pattern; the guard
        // is "default = 0" rather than "is null" because the slot is
        // an int. A persisted-zero value on a reminder-driven replay
        // is indistinguishable from "never captured", and the saga's
        // own pre-validation rejects zero-entry batches before reaching
        // PrepareAsync, so a legitimate capture is always non-zero.
        if (state.State.AtomicBatchSize == 0)
        {
            state.State.AtomicBatchSize = entries.Count;
        }

        // Saga start tick capture-once. Stamps the wall-clock UTC tick
        // on the first PrepareAsync entry so the
        // orleans.lattice.atomic_write.duration histogram emitted on
        // CompleteSagaAsync reflects true end-to-end saga cost,
        // including any time spent suspended across silo restarts.
        // Zero is the "never captured" sentinel; a reminder-driven
        // replay that finds a non-zero value preserves the original
        // start tick rather than restamping it.
        if (state.State.SagaStartedAtTicks == 0)
        {
            state.State.SagaStartedAtTicks = DateTimeOffset.UtcNow.UtcTicks;
        }

        var lattice = grainFactory.GetGrain<ILattice>(treeId);
#if LATTICE_DIAG
        var swRouting = System.Diagnostics.Stopwatch.StartNew();
        DiagSink.Write($"[DIAG saga-prepare-routing-enter] op={OperationKey} tree={treeId}");
#endif
        // forceRefresh:true at saga entry: the saga's TouchedShards
        // capture, per-key SetAsync routing, and BroadcastTerminalsAsync
        // drift correction all derive from this initial snapshot. A
        // stale activation-cached map here would seed the saga with the
        // pre-reshard physical shard set, and even though the broadcast
        // pass re-resolves with forceRefresh:true, the per-key SetAsync
        // loop in ExecutePhaseAsync routes through the public
        // ILattice surface against the LatticeGrain's own cache - if
        // that cache is also stale, some keys land on shards that have
        // since lost ownership of their slot, leaving the pending-tx
        // bucket on the wrong physical shard. Starting the saga with a
        // freshly-forced cache invalidation propagates the new map to
        // every subsequent ILattice call from this activation and so
        // anchors the saga to the post-migration topology.
        var routing = await lattice.GetRoutingAsync(forceRefresh: true);
#if LATTICE_DIAG
        DiagSink.Write($"[DIAG saga-prepare-routing-exit] op={OperationKey} tree={treeId} physicalTree={routing.PhysicalTreeId} elapsedMs={swRouting.Elapsed.TotalMilliseconds:F0}");
#endif
        var nowTicks = DateTimeOffset.UtcNow.UtcTicks;
        var walPartitions = await ResolveWalPartitionsAsync(routing, entries);

        // Touched-shard set, and for a guarded saga the pre-saga value capture.
        // Group keys by their routed shard once (one Map.Resolve per entry).
        // The distinct touched-shard set is read off the bucket keys and
        // sorted for stable persistence ordering; it drives the post-execute
        // terminal broadcast loop (one AppendTxTerminalAsync per physical
        // shard). A migration that remaps slots between prepare and broadcast
        // is handled in BroadcastTerminalsAsync via StaleShardRoutingException /
        // StaleTreeRoutingException retry, which re-resolves the owner against
        // a fresh routing snapshot.
        var physicalShards = routing.Map.GetPhysicalShardIndices();
        var shardBuckets = ShardFanout.BucketIndices(
            entries,
            static e => e.Key,
            routing.Map,
            physicalShards,
            ShardFanout.BucketCapacity(entries.Count, physicalShards.Count));

        // Derive the sorted distinct touched-shard set directly from the
        // bucket keys computed above rather than resolving every key a
        // second time into a separate HashSet: the bucket dictionary keys
        // already are the distinct touched shards. Saves one HashSet<int>
        // allocation plus a full second Map.Resolve pass over the batch on
        // every saga prepare.
        var touchedSorted = new List<int>(shardBuckets.Count);
        foreach (var (shardIndex, _) in shardBuckets)
            touchedSorted.Add(shardIndex);
        // The dense fan-out already emits ascending shard indices; the sort
        // only does work on the hashed fallback, and the list is one entry
        // per physical shard either way.
        touchedSorted.Sort();
        state.State.TouchedShards = touchedSorted;
        state.State.BoundPhysicalTreeId = routing.PhysicalTreeId;
        state.State.RoutingEpoch = routing.Map.Version;
        state.State.WalPartitions = walPartitions;

        // The captured pre-saga values feed guard evaluation only - no
        // compensation path reads them, because an abort never writes. An
        // unguarded saga therefore skips the capture: it would cost one
        // serial shard-root read per touched shard, queued behind every
        // other saga's capture on that shard, and was most of a 64-key
        // saga's time under multi-silo load.
        var guardFailed = false;
        if (state.State.Guard is { } guardNode)
        {
            // ONE batched GetRawEntriesAsync RPC per distinct shard in
            // parallel - one Task allocation per touched shard, never per
            // key. The per-shard call returns a list aligned by index with
            // its input keys, so the scatter back into PreValues tracks
            // (key -> original entry index) explicitly.
            var preValuesArray = new AtomicPreValue[entries.Count];
            var capturePending = new List<Task>(shardBuckets.Count);
            foreach (var (shardIndex, bucket) in shardBuckets)
            {
                capturePending.Add(CaptureShardAsync(lattice, routing, shardIndex, entries, bucket, preValuesArray, nowTicks));
            }
#if LATTICE_DIAG
            var swCapture = System.Diagnostics.Stopwatch.StartNew();
            DiagSink.Write($"[DIAG saga-prepare-capture-enter] op={OperationKey} tree={treeId} buckets={shardBuckets.Count}");
#endif
            await Task.WhenAll(capturePending);
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG saga-prepare-capture-exit] op={OperationKey} tree={treeId} elapsedMs={swCapture.Elapsed.TotalMilliseconds:F0}");
#endif

            // Materialise the array into the persisted list in input order.
            state.State.PreValues = new List<AtomicPreValue>(preValuesArray);

            // Evaluate the predicate against every key's pre-saga snapshot.
            // The whole batch is gated - a single non-match (or a key with no
            // live pre-saga value) aborts before any write, so the saga
            // commits nothing. The decision is made here, once, against the
            // captured snapshot rather than against post-prepare data, and is
            // persisted with the phase, so a resumed saga never re-evaluates
            // it against data that has moved on.
            //
            // Eligibility is a pure function of the guard tree, and the whole
            // batch folds against that one tree, so resolve it once instead of
            // re-walking the tree for every captured pre-value.
            var guardFastPath = LatticePredicateEvaluator.IsFastPathEligible(guardNode);
            for (int i = 0; i < preValuesArray.Length; i++)
            {
                var pre = preValuesArray[i];
                if (!pre.Existed || !LatticePredicateEvaluator.Matches(pre.Value, guardNode, guardFastPath))
                {
                    guardFailed = true;
                    break;
                }
            }
        }

        state.State.Phase = guardFailed
            ? AtomicWritePhase.PreconditionFailed
            : AtomicWritePhase.Execute;
#if LATTICE_DIAG
        var swPersist = System.Diagnostics.Stopwatch.StartNew();
        DiagSink.Write($"[DIAG saga-prepare-persist-enter] op={OperationKey} tree={treeId}");
#endif
        try
        {
            await WriteSagaStateAsync("prepare");
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG saga-prepare-persist-exit] op={OperationKey} tree={treeId} elapsedMs={swPersist.Elapsed.TotalMilliseconds:F0}");
#endif
        }
        catch (Exception ex)
        {
            // A terminal PreconditionFailed write that landed and then reported
            // a conflict (issue #3572) is confirmed by a re-read, and then falls
            // through to the terminal cleanup below rather than skipping it.
            var fingerprint = state.State.KeyFingerprint;
            if (!(guardFailed
                && GrainStateWriteFaults.IsTranslatedConflict(ex)
                && await ConfirmLandedTerminalAsync(
                    s => s.Phase == AtomicWritePhase.PreconditionFailed
                        && s.KeyFingerprint.AsSpan().SequenceEqual(fingerprint),
                    "precondition-failed")))
            {
#if LATTICE_DIAG
                DiagSink.Write($"[DIAG saga-prepare-persist-fail] op={OperationKey} tree={treeId} elapsedMs={swPersist.Elapsed.TotalMilliseconds:F0}");
#endif
                state.State.Phase = prevPhase;
                state.State.TreeId = prevTreeId;
                state.State.Entries = prevEntries;
                state.State.PreValues = prevPreValues;
                state.State.NextIndex = prevNextIndex;
                state.State.RetriesOnCurrentStep = prevRetriesOnCurrentStep;
                state.State.FailureMessage = prevFailureMessage;
                state.State.KeyFingerprint = prevKeyFingerprint;
                state.State.TransactionId = prevTransactionId;
                state.State.Delta = prevDelta;
                state.State.VectorClock = prevVectorClock;
                state.State.AtomicBatchSize = prevAtomicBatchSize;
                state.State.SagaStartedAtTicks = prevSagaStartedAtTicks;
                state.State.TouchedShards = prevTouchedShards;
                state.State.BoundPhysicalTreeId = prevBoundPhysicalTreeId;
                state.State.RoutingEpoch = prevRoutingEpoch;
                state.State.WalPartitions = prevWalPartitions;
                throw;
            }
        }

        // The checkpoint persisted Execute with nothing dispatched yet: the first
        // dispatch of this transaction's prepares in this activation may take its
        // stamps from the prepares' own answers (issue #6900).
        _freshPrepareDispatchPending = state.State.Phase == AtomicWritePhase.Execute;

        // Guard rejected the batch: the saga is terminal in
        // PreconditionFailed with no prepare-phase writes issued (those happen
        // later, in ExecutePhaseAsync), so there is nothing to compensate.
        // Tear down the keepalive reminder and start the retention countdown,
        // mirroring CompleteSagaAsync's terminal cleanup.
        if (guardFailed)
        {
            await UnregisterKeepaliveAsync();
            await SlideTtlAsync();
            _terminalRetentionEnsured = true;
            return;
        }

        // Bulk pre-register the saga's pre-computed touched-shard set
        // with the per-tree TxRegistry as a single linearised write.
        // This collapses the N per-shard RegisterParticipantAsync
        // writes that ShardRootGrain.RecordAffectedLeafIfPreparedAsync
        // would otherwise issue (one WriteStateAsync per touched shard,
        // serialised through the per-tree registry's single activation)
        // into one WriteStateAsync per saga. The per-shard path stays
        // in place as the drift-correction safety net for keys whose
        // routing flips between Prepare and Execute, and short-circuits
        // to a no-op for any slot this bulk call has already populated.
        //
        // Best-effort: a registry RPC failure here does NOT fail the
        // saga. The per-shard RegisterParticipantAsync calls run from
        // each ShardRootGrain's prepare-phase write and remain the
        // authoritative population path; the bulk call is purely a
        // write-coalescing optimisation. Swallowing the throw keeps
        // saga semantics identical to the pre-bulk implementation
        // when the registry is transiently unreachable.
        if (state.State.TransactionId != Guid.Empty && touchedSorted.Count > 0)
        {
            try
            {
                var registry = RegistryFor(treeId, state.State.TransactionId);
                await registry.RegisterParticipantsAsync(state.State.TransactionId, touchedSorted);
                _participantRowShards = touchedSorted;
#if LATTICE_DIAG
                DiagSink.Write($"[DIAG saga-prepare-bulk-register-exit] op={OperationKey} tx={state.State.TransactionId} shards={touchedSorted.Count}");
#endif
            }
            catch (Exception ex)
            {
                Logger.LogDebug(
                    ex,
                    "Atomic-write saga {OperationKey}: bulk participant pre-register failed; falling back to per-shard registration (saga unaffected).",
                    OperationKey);
#if LATTICE_DIAG
                DiagSink.Write($"[DIAG saga-prepare-bulk-register-fail] op={OperationKey} tx={state.State.TransactionId} shards={touchedSorted.Count} ex={ex.GetType().Name}");
#endif
            }
        }
    }

    /// <summary>
    /// Asks the per-tree transaction registry whether a new saga may start
    /// (issue #3475). Throws <see cref="LatticeSaturatedException"/> with
    /// <see cref="LatticeSaturationSource.TxRegistryCapacity"/> when the
    /// registry's persisted row is at its admission budget. Called only on the
    /// fresh-saga path, before any state is mutated or persisted, so a replay
    /// of an already-admitted saga is never refused.
    /// </summary>
    /// <remarks>
    /// The registry is sharded per tree (issue #3501) and the shard is carried in
    /// the transaction id, so admission first mints the saga's id and asks the
    /// shard that id routes to. The minted id is held in the transient
    /// <see cref="admittedTransactionId"/> rather than in persisted state, so a
    /// failed Prepare persist still reverts <c>TransactionId</c> exactly;
    /// <see cref="PrepareAsync"/> adopts it. A refusal clears it so a retry of
    /// the same saga draws a fresh shard rather than re-knocking on a saturated
    /// one.
    /// </remarks>
    private async Task EnsureTxRegistryAdmissionAsync(string treeId)
    {
        if (state.State.TransactionId != Guid.Empty)
        {
            await RegistryFor(treeId, state.State.TransactionId).EnsureSagaAdmissionAsync();
            return;
        }

        if (admittedTransactionId == Guid.Empty)
        {
            admittedTransactionId = TxRegistryRouting.MintTransactionId(TxRegistryRouting.ResolveShardCount(optionsMonitor));
        }

        try
        {
            await RegistryFor(treeId, admittedTransactionId).EnsureSagaAdmissionAsync();
        }
        catch
        {
            admittedTransactionId = Guid.Empty;
            throw;
        }
    }

    /// <summary>
    /// Transaction id minted by <see cref="EnsureTxRegistryAdmissionAsync"/> and
    /// not yet persisted. Transient by design: a deactivation before Prepare
    /// persists simply re-runs admission for a fresh id.
    /// </summary>
    private Guid admittedTransactionId;

    /// <summary>
    /// Returns the registry shard owning <paramref name="txid"/> on
    /// <paramref name="treeId"/> (see <see cref="TxRegistryRouting"/>).
    /// </summary>
    private ITxRegistryGrain RegistryFor(string treeId, Guid txid) =>
        TxRegistryRouting.GetRegistry(grainFactory, treeId, txid);

    // One reference per shard for the saga's lifetime (#6896): a saga reaches each
    // touched shard up to four times - the read-back's closure probe and read, the
    // broadcast's closure probe and terminal - and resolving a reference formats its
    // key, reads the interface's grain type through reflection and builds a proxy.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<(string PhysicalTreeId, int ShardIndex), IShardRootGrain> _shardRoots = new();

    private IShardRootGrain ShardRoot(string physicalTreeId, int shardIndex) =>
        _shardRoots.GetOrAdd(
            (physicalTreeId, shardIndex),
            static (key, factory) => factory.GetGrain<IShardRootGrain>($"{key.PhysicalTreeId}/{key.ShardIndex}"),
            grainFactory);

    // The keepalive reminder this activation last registered (#6896), whose ETag
    // lets UnregisterKeepaliveAsync drop it without looking it up first.
    private IGrainReminder? _keepaliveReminder;

    /// <summary>
    /// The shard set this activation last durably registered as the saga's
    /// participant row, so <see cref="EnsureParticipantRowAsync"/> skips the
    /// registry round trip in the common case where the prepare phase's bulk
    /// registration already landed it.
    /// </summary>
    private IReadOnlyList<int>? _participantRowShards;

    /// <summary>
    /// Makes the saga's participant row in its own tree's registry a precondition
    /// of every prepare dispatch (issue #4632). The row is what tells a
    /// forwarded prepare of a live saga from one delivered after the saga was
    /// forgotten and its decision pruned: only <see cref="ITxRegistryGrain.ForgetAsync"/>
    /// removes it, and a forwarded registration never recreates it, so the
    /// destination leaf refuses a forwarded prepare whose saga the registry
    /// reports undecided and holds no row for. A live saga must therefore never
    /// be without one, or its own forwarded prepares would be refused. The prepare
    /// phase's bulk registration is best-effort, and a reminder-driven re-entry
    /// resumes in the execute phase without it, so the execute phase re-asserts
    /// the row before dispatching - a no-op write when every shard is already
    /// recorded - and a registry fault fails the step.
    /// </summary>
    private async Task EnsureParticipantRowAsync()
    {
        var txid = state.State.TransactionId;
        var shards = state.State.TouchedShards;
        if (txid == Guid.Empty
            || state.State.NextIndex >= state.State.Entries.Count
            || ReferenceEquals(_participantRowShards, shards))
        {
            return;
        }

        // An empty touched set (a saga persisted before the set was recorded)
        // still needs a row; shard 0 stands in, and a terminal routed to a
        // shard that holds none of the batch's keys is a no-op there.
        IReadOnlyList<int> row = shards.Count > 0 ? shards : [0];
        await TxRegistryWriteRetry.RunAsync(
            (registry: RegistryFor(state.State.TreeId, txid), txid, row),
            static s => s.registry.RegisterParticipantsAsync(s.txid, s.row));
        _participantRowShards = shards;
    }

    /// <summary>
    /// Per-shard pre-saga capture helper used by <see cref="PrepareAsync"/>.
    /// Issues a single <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetRawEntriesAsync"/>
    /// call for every key in <paramref name="bucket"/>, scatters the
    /// response into <paramref name="preValues"/> at each entry's
    /// original input index, and retries on a stale-routing throw with
    /// the same deadline-bounded budget the prior per-entry loop used.
    /// <paramref name="initialRouting"/> is the snapshot the caller
    /// already fetched once at the head of <see cref="PrepareAsync"/>;
    /// the helper reuses it on the first attempt and only re-fetches
    /// after a stale-routing throw, preserving the routing-refresh
    /// accounting the prior per-entry loop established (one fetch at
    /// PrepareAsync start + one per stale-throw + one in
    /// BroadcastTerminalsAsync's drift-correction pass).
    /// </summary>
    private async Task CaptureShardAsync(
        ILattice lattice,
        RoutingInfo initialRouting,
        int shardIndex,
        List<KeyValuePair<string, byte[]>> entries,
        List<int> bucket,
        AtomicPreValue[] preValues,
        long nowTicks)
    {
        // The catch blocks unconditionally fire so the original
        // stale-routing throw surfaces to the caller once the wall-clock
        // budget elapses; a when-filter on the catch could race against
        // the loop condition and exit silently.
        var deadline = DateTime.UtcNow + StaleRoutingRetryBudget;
        var refused = new RefusedCallRetry();
        var routing = initialRouting;
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
#if LATTICE_DIAG
        var swCapShard = System.Diagnostics.Stopwatch.StartNew();
        int capAttempts = 0;
        DiagSink.Write($"[DIAG capture-shard-enter] op={OperationKey} shard={shardIndex} physTree={routing.PhysicalTreeId} keys={bucket.Count}");
#endif
        while (true)
        {
            var keys = new List<string>(bucket.Count);
            foreach (var index in bucket) keys.Add(entries[index].Key);

            List<LwwEntry?>? raws = null;
            try
            {
                var shard = ShardRoot(routing.PhysicalTreeId, shardIndex);
#if LATTICE_DIAG
                capAttempts++;
                var swCall = System.Diagnostics.Stopwatch.StartNew();
                DiagSink.Write($"[DIAG capture-shard-call-enter] op={OperationKey} shard={shardIndex} physTree={routing.PhysicalTreeId} attempt={capAttempts}");
#endif
                raws = await shard.GetRawEntriesAsync(keys);
#if LATTICE_DIAG
                DiagSink.Write($"[DIAG capture-shard-call-exit] op={OperationKey} shard={shardIndex} physTree={routing.PhysicalTreeId} attempt={capAttempts} elapsedMs={swCall.Elapsed.TotalMilliseconds:F0}");
#endif
            }
            catch (StaleShardRoutingException stale)
            {
                // Adaptive shard split / reshard remapped at least one
                // slot in this bucket. Refresh routing and re-bucket
                // remaining keys against the new map: a refresh alone
                // is not enough because the per-bucket call addresses
                // the OLD shardIndex, which still owns only a subset
                // (or none) of the bucket's keys after migration. The
                // forceRefresh:true overload is required - the
                // LatticeGrain is a StatelessWorker with per-activation
                // cached routing whose private invalidation hooks only
                // fire on the grain's own internal stale-routing
                // catches; an external caller cannot otherwise force a
                // cache refresh, so a plain GetRoutingAsync() retry
                // would spin against the same stale map indefinitely.
#if LATTICE_DIAG
                DiagSink.Write($"[DIAG capture-shard-stale-shard] op={OperationKey} shard={shardIndex} physTree={routing.PhysicalTreeId} attempt={capAttempts} elapsedMs={swCapShard.Elapsed.TotalMilliseconds:F0} deadlineRemainMs={(deadline - DateTime.UtcNow).TotalMilliseconds:F0}");
#endif
                if (DateTime.UtcNow >= deadline) throw;
                await Task.Delay(refused.NextPause(routing.PhysicalTreeId, routing.Map.Version, stale.IsForwardRefusal, deadline - DateTime.UtcNow));
                routing = await lattice.GetRoutingAsync(forceRefresh: true);
                var rebucketed = new Dictionary<int, List<int>>();
                foreach (var index in bucket)
                {
                    var newOwner = routing.Map.Resolve(entries[index].Key);
                    if (!rebucketed.TryGetValue(newOwner, out var list))
                        rebucketed[newOwner] = list = new List<int>();
                    list.Add(index);
                }
                // Fast path: every key still routes to the same shard
                // we just queried (so the throw came from an alias
                // swap or a transient inconsistency, not a real
                // migration of this bucket's keys). Retry against the
                // refreshed physical tree id without recursing.
                if (rebucketed.Count == 1 && rebucketed.ContainsKey(shardIndex))
                    continue;
                // Migration: fan out the bucket across its new owners.
                // Each sub-bucket recursively goes through the same
                // stale-routing recovery loop, so cascading splits
                // converge in O(splits) per affected key.
                var pending = new List<Task>(rebucketed.Count);
                foreach (var (newShardIdx, subBucket) in rebucketed)
                    pending.Add(CaptureShardAsync(lattice, routing, newShardIdx, entries, subBucket, preValues, nowTicks));
                await Task.WhenAll(pending);
                return;
            }
            catch (StaleTreeRoutingException)
            {
                // Tree alias was swapped mid-saga (online resize /
                // reshard); refresh routing and retry against the new
                // physical tree. shardIndex is preserved because alias
                // swap does not remap virtual slots, only the physical
                // tree's storage suffix. Same force-refresh rationale
                // as the StaleShardRoutingException catch above.
#if LATTICE_DIAG
                DiagSink.Write($"[DIAG capture-shard-stale-tree] op={OperationKey} shard={shardIndex} physTree={routing.PhysicalTreeId} attempt={capAttempts} elapsedMs={swCapShard.Elapsed.TotalMilliseconds:F0} deadlineRemainMs={(deadline - DateTime.UtcNow).TotalMilliseconds:F0}");
#endif
                if (DateTime.UtcNow >= deadline) throw;
                await Task.Delay(refused.NextPause(routing.PhysicalTreeId, deadline - DateTime.UtcNow));
                routing = await lattice.GetRoutingAsync(forceRefresh: true);
                continue;
            }
            catch (LatticeSaturatedException opening) when (
                ShardActivationRetry.IsRetryableSaturation(opening)
                && System.Diagnostics.Stopwatch.GetElapsedTime(started) < optionsMonitor.Get(state.State.TreeId).LeafReplayBarrierWaitBudget)
            {
                // A leaf that takes long to open refuses this read at once, because a wait there
                // would hold its shard up (issue #7015). The saga can wait instead.
                await Task.Delay(OpeningLeafPause);
                continue;
            }

            // Success: scatter raws into preValues at each entry's
            // original input index. raws is aligned by index with
            // the keys list we built above, which itself preserves
            // bucket order.
            for (int i = 0; i < bucket.Count; i++)
            {
                var raw = raws![i];
                var existed = raw is not null
                    && !raw.Value.IsTombstone
                    && !raw.Value.ToLwwValue().IsExpired(nowTicks);
                preValues[bucket[i]] = new AtomicPreValue
                {
                    Key = entries[bucket[i]].Key,
                    Value = existed ? raw!.Value.Value : null,
                    Existed = existed,
                    ExpiresAtTicks = existed ? raw!.Value.ExpiresAtTicks : 0,
                    OriginClusterId = existed ? raw!.Value.OriginClusterId : null,
                    VectorClock = existed ? RowNotes.Without(raw!.Value.VectorClock) : null,
                };
            }
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG capture-shard-exit] op={OperationKey} shard={shardIndex} attempts={capAttempts} elapsedMs={swCapShard.Elapsed.TotalMilliseconds:F0}");
#endif
            return;
        }
    }

    /// <summary>
    /// Broadcasts the saga's terminal mark
    /// (<see cref="MutationKind.TxCommit"/> on
    /// <paramref name="committed"/> = <see langword="true"/>;
    /// <see cref="MutationKind.TxAbort"/> otherwise) to every physical
    /// shard the prepare phase touched, by calling
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.AppendTxTerminalAsync"/>
    /// once per shard.
    /// <para>
    /// The shard set is read from the persisted
    /// <see cref="AtomicWriteState.TouchedShards"/>. If that list is
    /// empty (legacy saga state from before the field existed, or a
    /// reactivation after a crash that pre-dated this field) the
    /// touched shard set is reconstructed by re-resolving every entry
    /// against a freshly fetched routing snapshot and persisted in
    /// place so subsequent retries skip the recomputation.
    /// </para>
    /// <para>
    /// Each per-shard call is wrapped in a one-shot retry on
    /// <see cref="StaleShardRoutingException"/> (a slot moved between
    /// prepare and broadcast) and
    /// <see cref="StaleTreeRoutingException"/> (a tree alias was
    /// swapped mid-saga, e.g. by online resize). The retry refreshes
    /// the routing snapshot via <see cref="Orleans.Lattice.ILattice.GetRoutingAsync(System.Threading.CancellationToken)"/>
    /// and re-broadcasts under the new physical tree id; re-delivery
    /// to a shard that already saw the terminal is a no-op via the
    /// leaf-side recently-terminal dedup, so retries on the happy
    /// path are safe too. Per-shard calls run in parallel because
    /// each shard's append is independent.
    /// </para>
    /// </summary>
    /// <param name="committed">Whether the saga committed.</param>
    /// <param name="prefetchedClosure">
    /// The fan-out's split-forward closure, started while the decision was
    /// recorded (see <see cref="BeginBroadcastClosure"/>); used only when it was
    /// resolved for this physical tree from exactly the touched shards the
    /// broadcast settles on (issue #6896).
    /// </param>
    private async Task BroadcastTerminalsAsync(bool committed, PrefetchedClosure? prefetchedClosure = null)
    {
        var transactionId = state.State.TransactionId;
        if (transactionId == Guid.Empty)
        {
            // Defensive: Saga should never reach broadcast without a
            // minted transaction id. If it does (legacy persisted
            // state, or a code path that bypassed StampTransactionId),
            // there is no per-shard linearization point to mark, so
            // skip the broadcast. The saga still completes - but the
            // residue is NOT self-limiting. Prepared writes (if any)
            // stay bucketed in the leaves' pending-tx maps until an
            // operator drops them. They do NOT age out of replay:
            // a prepare leaves those maps only via ApplyTxCommit /
            // ApplyTxAbort on the terminal-replay path, and skipping
            // the broadcast is exactly what guarantees no terminal
            // ever arrives. The resident prepare then clamps the
            // leaf's incremental flush ceiling strictly below its own
            // offset, which pins the WAL prefix holding it, so every
            // later activation re-reads it and re-derives the same
            // clamp (issue #2183).
            Logger.LogWarning(
                "Atomic-write saga {OperationKey}: skipping terminal broadcast - no transaction id is set on persisted state.",
                OperationKey);
            return;
        }

        // Shutdown-refused fast-fail. When the saga's batched
        // dispatch failed with the writer-side WalDrainBudget
        // refusal, skip the per-shard terminal RPC fan-out below -
        // every per-shard call would route through the same drained
        // WalCommitLogWriter on the same silo and fail identically
        // with the same exception. The leaf-side pending-tx buckets
        // remain in place for the next saga activation (after silo
        // restart) to drive to a terminal outcome, exactly as a
        // pre-broadcast crash would. Without this gate the saga
        // burned through the broadcast's stale-routing retry budget
        // against the drained writer and surfaced the resulting
        // cascade as OrleansMessageRejectionException in the silo
        // log.
        if (!committed
            && state.State.FailureMessage is { } fm
            && fm.StartsWith(ShutdownRefusedFailurePrefix, StringComparison.Ordinal))
        {
            // Information-level (not Warning): the broadcast-skip is
            // the correct behaviour under host shutdown, not an
            // error. Warning would trip cohort-runner verdict
            // classifiers that count warn-or-error lines as
            // "exception lines".
            Logger.LogInformation(
                "Atomic-write saga {OperationKey}: skipping terminal broadcast - shutdown-refused (the owning WalCommitLogWriter is draining; per-shard terminal fan-out would fail identically).",
                OperationKey);
            return;
        }

        // Issue #4522: a saga whose execute phase ran on a silo that predates
        // the read-back reaches its commit broadcast with no stamps recorded.
        // Its buckets are still pending until this broadcast, so read them now.
        if (committed && state.State.Entries.Count > 0 && state.State.OriginalPrepareStampsPhysicalTreeId is null)
            await ReadBackBeforeBroadcastAsync().ConfigureAwait(true);

#if LATTICE_DIAG
        DiagSink.Write($"[DIAG broadcast-entry] op={OperationKey} tx={transactionId} committed={committed} initialTouched=[{string.Join(",", state.State.TouchedShards)}] entriesCount={state.State.Entries.Count}");
#endif

        // Reconstruct the touched-shard set on legacy state where the
        // slot was never populated. Persist the reconstruction so a
        // subsequent crash-resume can skip the rebuild.
        var lattice = grainFactory.GetGrain<ILattice>(state.State.TreeId);
        string? physicalTreeId = null;
        // Hoist the routing snapshot so the drift-correction pass and
        // the per-shard backstop-dict computation below reuse the same
        // GetRoutingAsync fetch. A second fetch would double-bill the
        // routing-refresh budget tracked by AtomicWriteGrainTests.StaleRouting
        // and obscures the contract that the broadcast pass takes
        // exactly one routing snapshot per non-trivial saga.
        RoutingInfo? routing = null;
        var aliasMovedSinceDecision = false;
        if (state.State.TouchedShards.Count == 0 && state.State.Entries.Count > 0)
        {
            routing = await lattice.GetRoutingAsync(forceRefresh: true);
            physicalTreeId = routing.PhysicalTreeId;
            var touched = new HashSet<int>();
            foreach (var entry in state.State.Entries)
            {
                touched.Add(routing.Map.Resolve(entry.Key));
            }
            var sorted = new List<int>(touched);
            sorted.Sort();
            // Class B snapshot/restore: a failure on this persist must revert
            // TouchedShards so the next reconstruction pass re-derives the set
            // rather than iterating the dirty in-memory list during the
            // remainder of this activation's broadcast.
            var prevTouchedShards = state.State.TouchedShards;
            state.State.TouchedShards = sorted;
            try
            {
                await WriteSagaStateAsync("broadcast-touched-init");
            }
            catch
            {
                state.State.TouchedShards = prevTouchedShards;
                throw;
            }
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG broadcast-reconstructed] op={OperationKey} tx={transactionId} touched=[{string.Join(",", state.State.TouchedShards)}]");
#endif
        }
        else if (state.State.Entries.Count > 0)
        {
            // Routing-drift correction: TouchedShards was captured from
            // the routing snapshot at the start of PrepareAsync, but
            // the per-entry SetAsync calls in ExecutePhaseAsync route
            // through the public ILattice surface which fetches a
            // fresh routing snapshot per call. If the shard map
            // changed between prepare and execute (an online reshard
            // / resize / shard-split landing mid-saga, which is
            // exactly what the chaos suite exercises), some entries'
            // prepared writes may have landed on a *different*
            // physical shard than the one captured in TouchedShards.
            // The terminal broadcast must reach EVERY shard that
            // could hold a pending-tx bucket for this saga, otherwise
            // those buckets are orphaned permanently: there is no
            // replay coordinator that ages them out, and no other
            // reaper of any kind. A prepare leaves the pending-tx
            // maps only via ApplyTxCommit / ApplyTxAbort on the
            // terminal-replay path (issue #2183). A reader routed to
            // that shard then surfaces the destination's pre-saga
            // value indefinitely, and the orphan additionally pins
            // the owning leaf's incremental flush ceiling.
            // Fix: re-resolve every entry against a
            // fresh routing snapshot and union the result into
            // TouchedShards. This is purely additive - old captures
            // are preserved (for sagas whose prepare landed on the
            // OLD owner before a migration moved the slot, the OLD
            // owner is in TouchedShards and the
            // TerminalFanOutResolver pass below BFS-expands the
            // OLD owner's MovedAwaySlots / SplitInProgress into the
            // broadcast's destination set).
            routing = _preDecisionRouting ?? await lattice.GetRoutingAsync(forceRefresh: true);
            _preDecisionRouting = null;
            physicalTreeId = routing.PhysicalTreeId;
            HashSet<int>? union = null;
            if (state.State.BoundPhysicalTreeId is { } bound
                && !string.Equals(routing.PhysicalTreeId, bound, StringComparison.Ordinal))
            {
                // An alias swap moved the logical tree after the commit decision
                // was recorded. The prepared writes sit on the bound copy, so the
                // terminals go there and the batch commits wholly on it - lost
                // with that copy rather than half-delivered to the new one by a
                // backstop that lands shard by shard (issue #4336). Nothing is
                // re-routed under the new copy's map.
                physicalTreeId = bound;
                aliasMovedSinceDecision = true;
            }
            else
            {
                foreach (var entry in state.State.Entries)
                {
                    var owner = routing.Map.Resolve(entry.Key);
                    if (state.State.TouchedShards.Contains(owner)) continue;
                    (union ??= new HashSet<int>(state.State.TouchedShards)).Add(owner);
                }
            }
            if (union is not null)
            {
                var sorted = new List<int>(union);
                sorted.Sort();
                // Class B snapshot/restore: a failure here leaves the union'd
                // TouchedShards dirty in memory. The remaining broadcast pass
                // would iterate the dirty set and double-fan-out terminal
                // appends to the union'd shards.
                var prevTouchedShards = state.State.TouchedShards;
                state.State.TouchedShards = sorted;
                try
                {
                    await WriteSagaStateAsync("broadcast-touched-drift");
                }
                catch
                {
                    state.State.TouchedShards = prevTouchedShards;
                    throw;
                }
#if LATTICE_DIAG
                DiagSink.Write($"[DIAG broadcast-drift-corrected] op={OperationKey} tx={transactionId} touched=[{string.Join(",", state.State.TouchedShards)}]");
#endif
            }
        }

        // Resolve the per-tree TxRegistry handle for the post-fan-out
        // late-participant fetch-loop below. It is non-null here only
        // when transactionId != Guid.Empty (the early-return at the top
        // of this method guarantees that precondition).
        //
        // The pre-fan-out registry participant *union* that used to live
        // here was removed: it is subsumed by the post-fan-out late-pass
        // loop. That loop re-fetches the registry participant set AFTER
        // the main fan-out and terminalises every shard not already
        // covered (using the identical per-shard values), so it discovers
        // the same authoritative participants the pre-fan-out union caught -
        // PLUS any that registered during the fan-out - in a single fetch. Correctness does not depend on
        // when a shard's terminal lands: RecordTerminalDecisionAsync wrote
        // the saga's commit/abort verdict to the registry BEFORE this
        // broadcast began, and that registry decision is the single
        // tree-wide read linearization point. A reader that hits a
        // not-yet-terminalled pending bucket on a registry-only old-owner
        // shard resolves through the registry to the already-recorded
        // verdict, so deferring that shard's cleanup terminal from the
        // main pass to the late pass is invisible to readers. In the
        // common no-split case the registry participant set is a subset of
        // the routing-derived (and drift-corrected) TouchedShards, so the
        // late-pass round-0 fetch finds nothing new and breaks - net one
        // fewer GetParticipantsAsync round-trip per saga (single-tree and,
        // composed, every cross-tree sub-saga).
        ITxRegistryGrain? registry = null;
        if (transactionId != Guid.Empty)
        {
            registry = RegistryFor(state.State.TreeId, transactionId);
        }

        if (state.State.TouchedShards.Count == 0)
        {
            // Empty saga (zero entries): no shard was touched, so no
            // terminal mark to broadcast.
            return;
        }

        // Seed the broadcast pass with the logical tree id as the
        // physical tree id. Under steady state (no online resize in
        // flight) logical and physical coincide, so the first attempt
        // succeeds and we save an RPC. If a resize alias-swap has
        // landed between prepare and broadcast, the first per-shard
        // call throws StaleTreeRoutingException and MarkOneShardAsync's
        // retry loop refreshes routing against the new physical tree -
        // amortised across the per-shard fan-out. When we just had to
        // reconstruct the touched-shard set above we already have a
        // fresh routing snapshot in hand and reuse it.
        physicalTreeId ??= state.State.TreeId;

        // Pre-resolve the transitive split-forward closure of
        // TouchedShards. Each shard root's GetSplitForwardTargetsAsync
        // reports its in-flight split destination (when one is
        // recorded) plus every distinct value in its MovedAwaySlots
        // map, and the resolver BFS-expands those wavefronts until
        // no new destinations are discovered. The expanded set
        // replaces the recursive ForwardSplitTerminalAsync hop that
        // ShardRootGrain.AppendTxTerminalAsync used to perform on
        // every receive: under cascading mid-saga splits that
        // recursion compounded into an unbounded RPC chain depth on
        // a single shard's turn, which tripped Orleans' default
        // response timeout (~30s) on deep multi-hop reshard chains
        // (e.g. 4 -> 8 reshard with cascading adaptive splits ending
        // at 11 physical shards). Pre-resolving here moves the fan-
        // out into the saga's own broadcast loop, where every
        // destination is reached in a single parallel hop. Persist
        // the expanded set so a crash-resume picks up the same
        // closure without re-running the BFS.
        //
        // A commit that carries values also asks each shard where it passes the
        // slots of the batch's keys (issue #6991).
        var backstopMap = committed && !aliasMovedSinceDecision ? routing?.Map : null;
        var closure = (prefetchedClosure is null
                ? null
                : await prefetchedClosure.TakeIfResolvedForAsync(physicalTreeId, state.State.TouchedShards))
            ?? await ResolveClosureAsync(physicalTreeId, state.State.TouchedShards, backstopMap);
        if (closure.Shards.Count != state.State.TouchedShards.Count)
        {
            state.State.TouchedShards = closure.Shards;
            await WriteSagaStateAsync("broadcast-touched-expand");
        }
#if LATTICE_DIAG
        DiagSink.Write($"[DIAG broadcast-expanded] op={OperationKey} tx={transactionId} touched=[{string.Join(",", state.State.TouchedShards)}]");
#endif

        // Compute per-shard subsets of the saga's committed values for
        // the cross-migration LWW backstop. The backstop fires on the
        // commit path only; on abort, the leaf-side handler drops the
        // pending bucket and the values are not surfaced. Each shard
        // receives ONLY the (key, value) pairs that route to it under
        // the routing snapshot in hand - the shard root performs the
        // further per-leaf grouping inside AppendTxTerminalAsync.
        //
        // The keys whose routing has DRIFTED since prepare (already
        // unioned into TouchedShards above) are routed to their NEW
        // owner here, so the destination shard's leaf receives the
        // backstop even when its prepare-phase shadow-forward was
        // dropped. A shard in TouchedShards that neither owns any of the
        // saga's keys nor is about to (the original owner of a migrated
        // slot, or a shard an earlier split gave other slots to) receives
        // a null backstop dict: its pending flip needs no value, and it
        // would store a row for a key it does not own (issue #6991).
        Dictionary<int, Dictionary<string, byte[]>>? perShardCommitted = null;
        if (committed && state.State.Entries.Count > 0 && !aliasMovedSinceDecision)
        {
            var routingForBackstop = routing ?? await lattice.GetRoutingAsync(forceRefresh: true);
            // The outer map is keyed by physical shard index and holds at most
            // one entry per physical shard, so size it to that count once
            // rather than rehashing it up the 3/7/17/... chain; each per-shard
            // bucket gets the shard-fair fraction of the saga's entries for the
            // same reason. The first-touch probe is folded to a single hash
            // through GetValueRefOrAddDefault, replacing the miss-then-store
            // pair that hashed the same index twice. The map stays a
            // Dictionary rather than a dense array because the fan-out below
            // also writes shard indices drawn from TouchedShards, which can
            // carry a transitively-discovered shard the current routing
            // snapshot does not list.
            var backstopShards = routingForBackstop.Map.GetPhysicalShardIndices();
            var backstopBucketCapacity = ShardFanout.BucketCapacity(
                state.State.Entries.Count, backstopShards.Count);
            perShardCommitted = new Dictionary<int, Dictionary<string, byte[]>>(backstopShards.Count);
            foreach (var entry in state.State.Entries)
            {
                var owner = routingForBackstop.Map.Resolve(entry.Key);
                ref var bucket = ref CollectionsMarshal.GetValueRefOrAddDefault(
                    perShardCommitted, owner, out _);
                bucket ??= new Dictionary<string, byte[]>(backstopBucketCapacity, StringComparer.Ordinal);
                bucket[entry.Key] = entry.Value;
            }
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG broadcast-perShardCommitted] op={OperationKey} tx={transactionId} shards=[{string.Join(",", perShardCommitted.Keys.Select(k => $"{k}({perShardCommitted[k].Count})"))}]");
#endif
        }

        // A shard the map does not name yet - the target of a migration that has
        // not swapped - gets the keys it is about to own, in case its prepared
        // bucket was dropped (sweep failure, drain race, a leaf restart).
        // Such a shard is told last, when the owner has said which keys it has a newer row for (issue #7002).
        var toldLast = perShardCommitted is null ? null : AddReceivedBackstops(perShardCommitted, backstopMap!, closure);
        if (toldLast?.IsSupersetOf(state.State.TouchedShards) == true)
            toldLast = null;

        // Where every shard can say what it passes on, each one that is sent values also says
        // where they belong now (issue #6991).
        var deliveries = perShardCommitted is not null && closure.SlotTargets is not null
            ? new ValueDeliveries(backstopMap!)
            : null;

#if LATTICE_DIAG
        DiagSink.Write($"[DIAG broadcast-initial-fanout] op={OperationKey} tx={transactionId} shards=[{string.Join(",", state.State.TouchedShards)}]");
#endif

        // The map this pass bucketed its backstop by: a terminal is followed to a
        // re-resolved physical tree only when that tree lays keys out the same way.
        var passMap = aliasMovedSinceDecision ? null : routing?.Map;
        var pending = new List<Task<WalRecord?>>(state.State.TouchedShards.Count);
        foreach (var shardIndex in state.State.TouchedShards)
        {
            if (toldLast?.Contains(shardIndex) == true)
                continue;
            IReadOnlyDictionary<string, byte[]>? subset = null;
            if (perShardCommitted is not null && perShardCommitted.TryGetValue(shardIndex, out var bucket))
                subset = bucket;
            pending.Add(MarkOneShardAsync(physicalTreeId, shardIndex, transactionId, committed, subset, passMap, deliveries));
        }

        if (toldLast is not null)
        {
            await Task.WhenAll(pending);
            foreach (var shardIndex in toldLast)
            {
                var values = perShardCommitted![shardIndex];
                pending.Add(MarkOneShardAsync(
                    physicalTreeId, shardIndex, transactionId, committed, deliveries?.WithoutReplaced(values) ?? values, passMap, deliveries, deliveries?.ReplacedOf(values)));
            }
        }

        var initialRecords = await Task.WhenAll(pending);
        // c2-xxiii: batched-WAL durability. The shard fan-out built one
        // WalRecord per touched shard but did not write any of them;
        // collapse the N serialised single-entry partition transactions
        // into one ICommitLogWriter.AppendManyAsync dispatch per
        // partition. The writer adapter already groups by partition
        // and fans out in parallel, so each WAL partition observes one
        // batched AppendBatchAsync rather than N stop-and-wait single
        // appends. Saga still awaits durability before returning.
        await FlushPendingTerminalsAsync(initialRecords);

        // Orphan-window closure: re-fetch participants and drain any
        // late arrivals. The initial fan-out above targets TouchedShards,
        // a routing-derived snapshot (drift-corrected and transitively
        // expanded, with no registry participant fetch), but a concurrent
        // TreeShardSplitGrain.RetroactiveSweepPreparedMutationsAsync
        // can register a destination shard as a participant via
        // RecordAffectedLeafIfPreparedAsync AFTER the snapshot and
        // BEFORE the saga calls ForgetAsync on the registry. Without
        // this loop, that late-arrived destination keeps an orphaned
        // _pendingTx bucket whose Decisions[txid] = Committed is still
        // recorded, so a reader routed to that destination resolves
        // the pending status to Committed and surfaces the saga's
        // pre-overlay value indefinitely (until the next saga's
        // shadow-overwrite, which the chaos suite caught as the
        // surviving visibility-race after the flat saga-terminal
        // fan-out eliminated the recursive-forward timeout failure
        // mode but left this orphan window open).
        //
        // Each iteration: (1) re-fetch the registry participants;
        // (2) diff against the already-terminalled set; (3)
        // transitively expand new arrivals via
        // TerminalFanOutResolver so any cascading-split children of
        // the new arrival are also reached; (4) fan terminals out
        // to the late shards using the same per-shard values as the
        // initial pass; (5) persist the updated TouchedShards so crash-resume picks up the same
        // closure. Bounded by MaxLateRefetchRounds - a round count, not
        // a wall-clock budget - to guarantee liveness under continuous
        // cascading splits. The leaf-side _recentlyTerminal dedup makes
        // re-targeting an already-terminalled shard a safe no-op, so an
        // extra round is harmless, but the loop is not a correctness
        // guarantee: a participant that registers after its last fetch -
        // whether it stopped on a round that found nothing new or on the
        // cap - receives no terminal from this saga. Its
        // prepared bucket is left to best-effort re-checks against the
        // registry's recorded decision - the split sweep's post-sweep
        // cleanup, while the decision is within TxDecisionRetention of
        // ForgetAsync, and the leaf's activation-time self-
        // terminalisation sweep, until the decision's row is pruned.
        if (registry is not null)
        {
            const int MaxLateRefetchRounds = 5;
            var terminalled = new HashSet<int>(state.State.TouchedShards);
            for (var latePass = 0; latePass < MaxLateRefetchRounds; latePass++)
            {
                var freshParticipants = await registry.GetParticipantsAsync(transactionId);
#if LATTICE_DIAG
                DiagSink.Write($"[DIAG broadcast-late-pass-fetch] op={OperationKey} tx={transactionId} pass={latePass} participants=[{string.Join(",", freshParticipants)}] alreadyTerminalled=[{string.Join(",", terminalled)}]");
#endif
                if (freshParticipants.Count == 0) break;
                var newlyArrived = new List<int>();
                foreach (var s in freshParticipants)
                {
                    if (!terminalled.Contains(s)) newlyArrived.Add(s);
                }
                if (newlyArrived.Count == 0) break;

                // With values to send, the shards already terminalled are asked again
                // too: the one that owns a late shard's keys is among them.
                var expanded = await ResolveClosureAsync(
                    physicalTreeId,
                    perShardCommitted is null ? newlyArrived : [.. terminalled, .. newlyArrived],
                    perShardCommitted is null ? null : backstopMap);
                var lateToSend = new List<int>();
                foreach (var s in expanded.Shards)
                {
                    if (terminalled.Add(s)) lateToSend.Add(s);
                }
#if LATTICE_DIAG
                DiagSink.Write($"[DIAG broadcast-late-pass-send] op={OperationKey} tx={transactionId} pass={latePass} newlyArrived=[{string.Join(",", newlyArrived)}] expanded=[{string.Join(",", expanded.Shards)}] lateToSend=[{string.Join(",", lateToSend)}]");
#endif
                if (lateToSend.Count == 0) break;

                if (perShardCommitted is not null)
                {
                    // Copied: what a shard was already sent is noted by reference.
                    foreach (var (shardIndex, values) in perShardCommitted.ToArray())
                        perShardCommitted[shardIndex] = new Dictionary<string, byte[]>(values, StringComparer.Ordinal);
                    AddReceivedBackstops(perShardCommitted, backstopMap!, expanded);
                }

                var latePending = new List<Task<WalRecord?>>(lateToSend.Count);
                foreach (var shardIndex in lateToSend)
                {
                    IReadOnlyDictionary<string, byte[]>? subset = null;
                    string[]? replaced = null;
                    if (perShardCommitted is not null && perShardCommitted.TryGetValue(shardIndex, out var existing))
                    {
                        subset = deliveries?.WithoutReplaced(existing) ?? existing;
                        replaced = deliveries?.ReplacedOf(existing);
                    }

                    latePending.Add(MarkOneShardAsync(physicalTreeId, shardIndex, transactionId, committed, subset, deliveries: deliveries, replaced: replaced));
                }
                var lateRecords = await Task.WhenAll(latePending);
                await FlushPendingTerminalsAsync(lateRecords);

                var sortedSent = new List<int>(terminalled);
                sortedSent.Sort();
                state.State.TouchedShards = sortedSent;
                await WriteSagaStateAsync("broadcast-touched-late");
            }
        }

        if (deliveries is not null)
            await SendMovedValuesAsync(physicalTreeId, transactionId, deliveries);

#if LATTICE_DIAG
        DiagSink.Write($"[DIAG broadcast-done] op={OperationKey} tx={transactionId} finalTouched=[{string.Join(",", state.State.TouchedShards)}]");
#endif
    }

    /// <summary>
    /// Resolves the optional <see cref="ICommitLogWriter"/> registered
    /// by <c>AddLattice</c>. Cached after first lookup. Returns
    /// <c>null</c> on single-node / unit-test deployments that bypass
    /// the WAL adapter entirely - in which case the per-shard
    /// <see cref="ShardRootGrain.AppendTxTerminalAsync"/> calls also
    /// return null and there is nothing to flush.
    /// </summary>
    private ICommitLogWriter? ResolveCommitLogWriter()
    {
        if (_commitLogWriterResolved) return _commitLogWriter;
        _commitLogWriterResolved = true;
        _commitLogWriter = GrainContext.ActivationServices?.GetService<ICommitLogWriter>();
        return _commitLogWriter;
    }
    private bool _commitLogWriterResolved;
    private ICommitLogWriter? _commitLogWriter;

    /// <summary>
    /// Whether the host runs replication, read from the optional
    /// <see cref="ILatticeReplicationContext"/>. Cached after first lookup;
    /// <c>false</c> when no context is registered. Gates the cross-tree
    /// membership record, whose only readers are replication's (#5073).
    /// </summary>
    private bool IsReplicationEnabled()
    {
        _replicationEnabled ??= GrainContext.ActivationServices?.GetService<ILatticeReplicationContext>()
            is { IsReplicationEnabled: true };
        return _replicationEnabled.Value;
    }
    private bool? _replicationEnabled;

    /// <summary>
    /// Resolves the optional <see cref="IWalSaturationSignal"/>
    /// registered by <c>AddLattice</c>. Cached after first lookup.
    /// Returns <c>null</c> on single-node / unit-test deployments that
    /// bypass the saturation sampler entirely - in which case the
    /// quiesce-on-Saturated gate inside <see cref="ExecutePhaseAsync"/>
    /// is silently skipped and the saga falls back to its pre-
    /// shutdown-detection behaviour (dispatch every batch immediately,
    /// retry on failure up to <see cref="MaxRetriesPerStep"/>). The
    /// shutdown-refused fail-fast on the
    /// <see cref="LatticeOptions.WalDrainBudget"/> exception shape
    /// is independent of the signal resolution - it keys off the
    /// exception message, not the signal - and remains effective on
    /// hosts that did not register a sampler.
    /// </summary>
    private IWalSaturationSignal? ResolveSaturationSignal()
    {
        if (_saturationSignalResolved) return _saturationSignal;
        _saturationSignalResolved = true;
        _saturationSignal = GrainContext.ActivationServices?.GetService<IWalSaturationSignal>();
        return _saturationSignal;
    }
    private bool _saturationSignalResolved;
    private IWalSaturationSignal? _saturationSignal;

    /// <summary>
    /// Resolves the optional <see cref="Microsoft.Extensions.Hosting.IHostApplicationLifetime"/>
    /// registered in the host. Cached after first lookup. Returns
    /// <c>null</c> on test deployments that bypass the host
    /// lifecycle. Consumed by <see cref="QuiesceOnSaturatedAsync"/>
    /// so the saga's quiesce wait bails immediately once the host
    /// starts shutting down (the saturation signal will never return
    /// to <see cref="WalSaturationState.Healthy"/> once the writer
    /// has drained, so waiting the full quiesce budget under
    /// shutdown is wasted wall-clock that contributes to the host's
    /// deactivation deadline).
    /// </summary>
    private Microsoft.Extensions.Hosting.IHostApplicationLifetime? ResolveLifetime()
    {
        if (_lifetimeResolved) return _lifetime;
        _lifetimeResolved = true;
        _lifetime = GrainContext.ActivationServices?.GetService<Microsoft.Extensions.Hosting.IHostApplicationLifetime>();
        return _lifetime;
    }
    private bool _lifetimeResolved;
    private Microsoft.Extensions.Hosting.IHostApplicationLifetime? _lifetime;

    /// <summary>
    /// Saga-coordinator quiesce gate: with a persisted partition
    /// snapshot and an <see cref="IWalPartitionSaturationSignal"/>,
    /// waits only on captured partitions that report
    /// <see cref="WalSaturationState.Saturated"/>. This interface is
    /// resolved independently of the tree-wide
    /// <see cref="IWalSaturationSignal"/>; a partition-only host is
    /// supported. The tree-wide signal is the fallback when the
    /// partition signal or its snapshot is unavailable. The selected
    /// signal is queried under the bound physical tree id, or
    /// <paramref name="treeId"/> while
    /// unbound, and recovery is awaited up to
    /// <c>min(MaxSagaQuiesceWait, perTree.WalAppendDispatchTimeout)</c>.
    /// Returns <see cref="SagaQuiesceOutcome.Proceed"/> on clean recovery,
    /// host-shutdown short-circuit, or when no signal is registered.
    /// Returns <see cref="SagaQuiesceOutcome.RoutingChanged"/> when a
    /// same-copy routing epoch changes during the wait, so the caller
    /// registers the refreshed participants and retries before dispatch.
    /// Returns <see cref="SagaQuiesceOutcome.StillSaturated"/> when the
    /// budget elapses with the selected partition or tree still
    /// <see cref="WalSaturationState.Saturated"/> so the caller can
    /// refuse with <see cref="LatticeSaturatedException"/> rather
    /// than re-dispatching the same RowKeys into a still-throttled
    /// storage account (which is the single-account 409-Conflict
    /// amplification regime documented in
    /// <c>benchmark/azure-throughput/throughput.md</c> section 32).
    /// <para>
    /// <b>Budget sizing.</b> The actual per-call budget is the
    /// minimum of <see cref="MaxSagaQuiesceWait"/> (30 s) and the
    /// per-tree <see cref="LatticeOptions.WalAppendDispatchTimeout"/>
    /// so the quiesce always wins over the writer-side admission
    /// deadline. The pre-quiesce-gate behaviour bounded the budget at
    /// a fixed 5 seconds, which was too short to span the typical
    /// 409-Conflict burst recovery window (1-10 s) and amplified the
    /// regime via saga-side retries.
    /// </para>
    /// </summary>
    private async Task<SagaQuiesceOutcome> QuiesceOnSaturatedAsync(string treeId)
    {
        var partitionSignal = GrainContext.ActivationServices?.GetService<IWalPartitionSaturationSignal>();
        var partitionScoped = partitionSignal is not null && state.State.WalPartitions.Count > 0;
        var signal = partitionScoped ? null : ResolveSaturationSignal();
        if (!partitionScoped && signal is null) return SagaQuiesceOutcome.Proceed;
        var saturationTreeId = state.State.BoundPhysicalTreeId ?? treeId;
        if (partitionScoped)
        {
            var anySaturated = false;
            foreach (var partition in state.State.WalPartitions)
            {
                if (partitionSignal!.GetCurrentState(saturationTreeId, partition) == WalSaturationState.Saturated)
                {
                    anySaturated = true;
                    break;
                }
            }
            if (!anySaturated) return SagaQuiesceOutcome.Proceed;
        }
        else if (signal!.GetCurrentState(saturationTreeId) != WalSaturationState.Saturated)
        {
            return SagaQuiesceOutcome.Proceed;
        }
        // Shutdown short-circuit: when the host has started shutting
        // down the WAL writer is also draining; the saturation signal
        // will never return Healthy because nothing will drain the
        // in-flight batches. Bail immediately so the saga's next
        // dispatch surfaces LatticeShuttingDownException via the
        // hard fast-path instead of burning the host-deactivation
        // budget on a wait that cannot succeed.
        var lifetime = ResolveLifetime();
        if (lifetime is not null && lifetime.ApplicationStopping.IsCancellationRequested)
        {
            return SagaQuiesceOutcome.Proceed;
        }
        // Cap the saga's wait at the per-tree WalAppendDispatchTimeout
        // so the quiesce gate always wins over the writer-side
        // admission deadline (which would otherwise surface the same
        // Saturated regime as a generic TimeoutException at the cap).
        // Read the per-tree options once per quiesce call so an
        // operator-side override takes effect immediately.
        var perTree = optionsMonitor.Get(treeId);
        var effectiveBudget = EffectiveQuiesceBudget(MaxSagaQuiesceWait, perTree.WalAppendDispatchTimeout);
        // Link the quiesce budget to the application-stopping token
        // when available so a shutdown that fires mid-wait short-
        // circuits the wait immediately rather than running out the
        // full quiesce budget.
        using var cts = lifetime is not null
            ? CancellationTokenSource.CreateLinkedTokenSource(lifetime.ApplicationStopping)
            : new CancellationTokenSource();
        if (effectiveBudget != Timeout.InfiniteTimeSpan)
        {
            cts.CancelAfter(effectiveBudget);
        }
        try
        {
            if (partitionScoped)
            {
                foreach (var partition in state.State.WalPartitions)
                {
                    if (partitionSignal!.GetCurrentState(saturationTreeId, partition) == WalSaturationState.Saturated)
                    {
                        await partitionSignal.WaitForHealthyAsync(saturationTreeId, partition, cts.Token).ConfigureAwait(true);
                    }
                }
            }
            else
            {
                await signal!.WaitForHealthyAsync(saturationTreeId, cts.Token).ConfigureAwait(true);
            }
            var refreshed = await grainFactory.GetGrain<ILattice>(treeId)
                .GetRoutingAsync(forceRefresh: true);
            if (string.Equals(refreshed.PhysicalTreeId, saturationTreeId, StringComparison.Ordinal)
                && state.State.RoutingEpoch != refreshed.Map.Version)
            {
                await RefreshRoutingSnapshotAsync(refreshed);
                return SagaQuiesceOutcome.RoutingChanged;
            }
            return SagaQuiesceOutcome.Proceed;
        }
        catch (OperationCanceledException)
        {
            // Disambiguate the two cancellation sources: host shutdown
            // (proceed - the dispatch will surface
            // LatticeShuttingDownException via the writer's drain
            // gate) versus quiesce budget expiry. On budget expiry,
            // re-check the signal once - if the tree recovered
            // between the wait expiring and us re-reading, suppress
            // the refusal so a borderline recovery is not penalised.
            if (lifetime is not null && lifetime.ApplicationStopping.IsCancellationRequested)
            {
                return SagaQuiesceOutcome.Proceed;
            }
            var stillSaturated = partitionScoped
                ? state.State.WalPartitions.Any(partition =>
                    partitionSignal!.GetCurrentState(saturationTreeId, partition) == WalSaturationState.Saturated)
                : signal!.GetCurrentState(saturationTreeId) == WalSaturationState.Saturated;
            if (!stillSaturated)
            {
                return SagaQuiesceOutcome.Proceed;
            }
            return SagaQuiesceOutcome.StillSaturated;
        }
    }

    internal static TimeSpan EffectiveQuiesceBudget(TimeSpan quiesceBudget, TimeSpan dispatchBudget)
    {
        if (quiesceBudget == Timeout.InfiniteTimeSpan)
            return dispatchBudget;
        if (dispatchBudget == Timeout.InfiniteTimeSpan)
            return quiesceBudget;
        return quiesceBudget < dispatchBudget ? quiesceBudget : dispatchBudget;
    }

    /// <summary>
    /// Returns true when the supplied exception is one of the
    /// terminal shutdown shapes the saga must fail-fast against
    /// (instead of consuming retry budget on a writer / activation
    /// chain that is provably not coming back this lifetime):
    /// <list type="bullet">
    /// <item><description><see cref="LatticeShuttingDownException"/> -
    /// the typed shutdown-back-pressure surface raised by
    /// <c>WalCommitLogWriter</c> when its drain gate fires, or
    /// re-thrown by a nested saga / public ILattice operator that
    /// already detected the regime. Single-check authoritative shape
    /// for callers that opted into the typed surface.</description></item>
    /// <item><description><see cref="InvalidOperationException"/> whose
    /// message names <see cref="LatticeOptions.WalDrainBudget"/> -
    /// the legacy untyped shape (kept for forward compatibility with
    /// rolling-upgrade peers that have not yet adopted the typed
    /// exception).</description></item>
    /// <item><description><see cref="OrleansMessageRejectionException"/>
    /// whose message contains the substring "Unable to create local
    /// activation" / "invalid activation" - the Orleans runtime's
    /// refusal to re-activate a leaf / shard-root grain that has
    /// already been deactivated under the same shutdown. This is the
    /// canonical shape on the RETRY attempt after the first WalDrain
    /// failure (the activation tore down between the two attempts) or
    /// on the FIRST attempt for a saga that lost the race to the
    /// drain entirely (the leaf was already deactivated when the
    /// saga reached its phase-2 broadcast).</description></item>
    /// </list>
    /// All three shapes share the property that the underlying cause
    /// is host shutdown and the next retry will fail identically, so
    /// the saga short-circuits the retry loop and the compensate-
    /// broadcast pass on any of them. The detection uses substring
    /// matches on stable identifiers for the non-typed shapes so a
    /// punctuation tweak does not silently disable the fast-fail.
    /// Walks any <see cref="AggregateException"/> the saga's parallel
    /// dispatch shape might wrap the inner failure in, and any
    /// wrapping <see cref="Exception.InnerException"/> chain.
    /// </summary>
    private static bool IsTerminalShutdownRefusal(Exception? ex)
    {
        if (ex is null) return false;
        if (ex is LatticeShuttingDownException) return true;
        if (ex is InvalidOperationException ioe
            && ioe.Message.Contains(nameof(LatticeOptions.WalDrainBudget), StringComparison.Ordinal))
        {
            return true;
        }
        // OrleansMessageRejectionException - the Orleans runtime
        // refused to re-activate a grain after it was deactivated.
        // Matched by type-name substring (rather than typed
        // reference) because the Orleans type is internal to the
        // Orleans.Runtime assembly and not addressable from this
        // file. The Contains check tolerates wrapping namespaces
        // (e.g. test doubles that suffix the rejection name) so the
        // unit suite can exercise the path without depending on
        // Orleans.Runtime internals. The message shape
        // ("Unable to create local activation" / "to invalid
        // activation") is stable across Orleans 7.x / 8.x and is the
        // documented signal that the activation chain has been torn
        // down for this lifetime.
        var typeName = ex.GetType().FullName;
        if (typeName is not null
            && typeName.Contains("OrleansMessageRejectionException", StringComparison.Ordinal)
            && (ex.Message.Contains("Unable to create local activation", StringComparison.Ordinal)
                || ex.Message.Contains("invalid activation", StringComparison.Ordinal)))
        {
            return true;
        }
        if (ex is AggregateException agg)
        {
            foreach (var inner in agg.InnerExceptions)
            {
                if (IsTerminalShutdownRefusal(inner)) return true;
            }
        }
        return ex.InnerException is { } innerEx && IsTerminalShutdownRefusal(innerEx);
    }

    /// <summary>
    /// Saga-coordinator predicate: returns true when
    /// <paramref name="ex"/> is the
    /// <see cref="LatticeSaturatedException"/> shape the saga's
    /// fast-path must catch and re-throw to the caller. Walks any
    /// <see cref="AggregateException"/> the saga's parallel dispatch
    /// shape might wrap the inner failure in, and any wrapping
    /// <see cref="Exception.InnerException"/> chain.
    /// <para>
    /// Distinct from <see cref="IsTerminalShutdownRefusal"/>: the
    /// saturation regime is recoverable (the caller can back off and
    /// retry), while the shutdown regime is one-way for the silo
    /// activation. The two predicates are evaluated in shutdown-wins
    /// order in the call site so a saga that fails under shutdown
    /// during a saturation episode surfaces as shutdown (which is
    /// the more-final caller signal).
    /// </para>
    /// </summary>
    private static bool IsTerminalSaturationRefusal(Exception? ex)
    {
        if (ex is null) return false;
        if (ex is LatticeSaturatedException) return true;
        if (ex is AggregateException agg)
        {
            foreach (var inner in agg.InnerExceptions)
            {
                if (IsTerminalSaturationRefusal(inner)) return true;
            }
        }
        return ex.InnerException is { } innerEx && IsTerminalSaturationRefusal(innerEx);
    }

    /// <summary>
    /// Whether <paramref name="ex"/>, through any <see cref="AggregateException"/> or
    /// inner-exception chain, carries a refusal raised by a transient storage fault on a
    /// WAL append (<see cref="LatticeSaturationSource.WalStorageFault"/>, issue #6863),
    /// whose outcome is unknown rather than refused.
    /// </summary>
    private static bool IsStorageFaultRefusal(Exception? ex)
        => HasSaturationSource(ex, LatticeSaturationSource.WalStorageFault);

    /// <summary>
    /// Whether <paramref name="ex"/>, through any <see cref="AggregateException"/> or
    /// inner-exception chain, carries a <see cref="LatticeSaturatedException"/> raised by
    /// <paramref name="source"/>.
    /// </summary>
    private static bool HasSaturationSource(Exception? ex, LatticeSaturationSource source)
    {
        if (ex is null) return false;
        if (ex is LatticeSaturatedException saturated && saturated.SaturationSource == source) return true;
        if (ex is AggregateException agg)
        {
            foreach (var inner in agg.InnerExceptions)
            {
                if (HasSaturationSource(inner, source)) return true;
            }
        }
        return ex.InnerException is { } innerEx && HasSaturationSource(innerEx, source);
    }

    /// <summary>
    /// Saga-coordinator attribution: walks the exception chain
    /// looking for a <see cref="LatticeSaturatedException"/> and
    /// returns its <see cref="LatticeSaturatedException.TreeId"/>.
    /// Returns <c>null</c> when no saturation exception is found or
    /// when the found exception's
    /// <see cref="LatticeSaturatedException.TreeId"/>
    /// is empty (in which case the call site falls back to the
    /// saga's own tree id).
    /// </summary>
    private static string? ExtractSaturationTreeId(Exception? ex)
    {
        if (ex is null) return null;
        if (ex is LatticeSaturatedException satEx)
        {
            return string.IsNullOrEmpty(satEx.TreeId) ? null : satEx.TreeId;
        }
        if (ex is AggregateException agg)
        {
            foreach (var inner in agg.InnerExceptions)
            {
                var fromInner = ExtractSaturationTreeId(inner);
                if (fromInner is not null) return fromInner;
            }
        }
        return ex.InnerException is { } innerEx ? ExtractSaturationTreeId(innerEx) : null;
    }

    /// <summary>
    /// c2-xxiii batched-WAL durability barrier. Filters out the null
    /// records produced by the no-WAL-adapter path and by
    /// already-marked / Guid.Empty / stale-routing-no-op shards, then
    /// dispatches the remainder through
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.ICommitLogWriter.AppendManyAsync"/> which groups by
    /// WAL partition and fans out one batched <see cref="IWalShardGrain.AppendBatchAsync"/>
    /// call per partition in parallel. Awaits all partition writes so
    /// the saga still observes WAL durability before returning - only
    /// the dispatcher shape changes. A null or empty record list is a
    /// no-op so single-node / unit-test deployments behave
    /// historically.
    /// </summary>
    private async Task FlushPendingTerminalsAsync(WalRecord?[] records)
    {
        if (records is null || records.Length == 0) return;
        var writer = ResolveCommitLogWriter();
        if (writer is null) return;
        List<WalRecord>? buffer = null;
        for (var i = 0; i < records.Length; i++)
        {
            // A copy a resize undo discarded has had its log released; a terminal
            // it took before the discard is discarded with it (issue #4474).
            if (records[i] is { } r && _discardedTerminalCopies?.Contains(r.TreeId) != true)
            {
                buffer ??= new List<WalRecord>(records.Length);
                buffer.Add(r);
            }
        }
        if (buffer is null) return;
        // Epic #5605, member 2: under the coordinator-terminal class, so a saga's
        // terminals do not raise the unstamped watermark of every partition it touched.
        await CoordinatorTerminalAppendFence.AppendManyAsync(writer, buffer, ResolveTerminalAppendFence(), CancellationToken.None);
    }

    private bool _terminalAppendFenceResolved;
    private CoordinatorTerminalAppendFence? _terminalAppendFence;

    /// <summary>
    /// This activation's coordinator-terminal append fence (epic #5605, member 2), or
    /// <see langword="null"/> when the silo provides no fence gate.
    /// </summary>
    private CoordinatorTerminalAppendFence? ResolveTerminalAppendFence()
    {
        if (!_terminalAppendFenceResolved)
        {
            _terminalAppendFence = CoordinatorTerminalAppendFence.Resolve(GrainContext.ActivationServices);
            _terminalAppendFenceResolved = true;
        }

        return _terminalAppendFence;
    }

    /// <summary>
    /// The physical copies this activation found discarded by a resize undo
    /// while broadcasting terminals; see <see cref="TerminalCopyWasDiscardedAsync"/>.
    /// </summary>
    private HashSet<string>? _discardedTerminalCopies;

    /// <summary>
    /// Whether the physical copy that refused a saga terminal is the destination
    /// of an undone resize, discarded by <see cref="ITreeDeletionGrain.DiscardDerivedPhysicalTreeAsync"/>.
    /// The undo discards every write that copy took, so a terminal addressed to it
    /// counts as delivered: the batch prepared on it is discarded with it, whole.
    /// Following the refusal to the copy the tree resolves to now - the old copy
    /// the undo restored, which lays keys out by the same map - would land the
    /// terminal and its committed-values backstop on some of that copy's shards
    /// only and tear the batch there, and refusing it outright would stall the
    /// saga on every retry (issue #4474). A purge never marks a copy discarded,
    /// so a resize's old copy is not answered here. Asked only on a refusal.
    /// </summary>
    private async Task<bool> TerminalCopyWasDiscardedAsync(string physicalTreeId)
    {
        if (_discardedTerminalCopies?.Contains(physicalTreeId) == true) return true;
        if (!await grainFactory.GetGrain<ITreeDeletionGrain>(physicalTreeId).IsDiscardedAsync()) return false;
        (_discardedTerminalCopies ??= new HashSet<string>(StringComparer.Ordinal)).Add(physicalTreeId);
        Logger.LogInformation(
            "Atomic-write saga {OperationKey}: terminal addressed to {PhysicalTreeId}, a copy a resize undo discarded, counts as delivered; its batch is discarded with the copy.",
            OperationKey,
            physicalTreeId);
        return true;
    }

    /// <summary>
    /// The routing to redeliver a refused terminal through when the physical copy
    /// that refused it is a resize's old copy whose purge has completed, or
    /// <see langword="null"/> when it is not (issue #4475). A purged copy refuses
    /// every terminal as a deleted tree, so a saga still bound to it - one whose
    /// broadcast outlived <c>SoftDeleteDuration</c> - would otherwise fail on
    /// every retry and never complete. The redirect is the copy the tree resolves
    /// to now; when that is still the refusing copy there is nothing to redeliver
    /// to. Asked only on a refusal. The purge is recognised by the refusal's
    /// type - a tombstoned shard refuses an unrouted terminal with
    /// <see cref="LatticeTreePurgedException"/> (issue #4503) - or, for the purge
    /// guard's plain refusal, by the copy's deletion record; never by message text.
    /// </summary>
    private async Task<RoutingInfo?> ResolvePurgedTerminalCopyRedirectAsync(string physicalTreeId, bool refusedAsPurged)
    {
        if (!refusedAsPurged && !await PurgedTreeRegistrationGuard.IsPurgedAsync(grainFactory, physicalTreeId)) return null;
        var refreshed = await grainFactory.GetGrain<ILattice>(state.State.TreeId).GetRoutingAsync(forceRefresh: true);
        return string.Equals(refreshed.PhysicalTreeId, physicalTreeId, StringComparison.Ordinal) ? null : refreshed;
    }

    /// <summary>
    /// Redelivers the terminal a purged copy's shard refused to the copy the tree
    /// resolves to now (issue #4475): to its shard at the same index, which the
    /// purged shard mirrored every prepared bucket into, to the shard that now owns
    /// each key the terminal covers, and to every split-forward target of those, so
    /// a bucket a migration has since moved on is reached too. The redelivered
    /// terminal carries no committed-values backstop: a purged copy had mirrored
    /// every bucket the saga prepared on it, so each target resolves the buckets it
    /// holds and a shard holding none treats the terminal as a no-op. Re-adding the
    /// backstop would only write the saga's values over later writes on shards the
    /// keys have since moved to. The terminals are made durable here, before
    /// returning, so the caller's batched flush has nothing further to append.
    /// </summary>
    private async Task<WalRecord?> RedeliverTerminalFromPurgedCopyAsync(
        string purgedCopyId,
        int shardIndex,
        Guid transactionId,
        bool committed,
        IReadOnlyDictionary<string, byte[]>? committedValues,
        ShardMap? passMap,
        RoutingInfo redirect)
    {
        IEnumerable<string> keys;
        if (committedValues is not null)
        {
            keys = committedValues.Keys;
        }
        else
        {
            var covered = new List<string>(state.State.Entries.Count);
            foreach (var entry in state.State.Entries)
            {
                if (passMap is null || passMap.Resolve(entry.Key) == shardIndex)
                    covered.Add(entry.Key);
            }
            keys = covered;
        }

        var seed = PurgedCopyTerminalTargets.Resolve(shardIndex, keys, redirect.Map);
        var targets = await TerminalFanOutResolver.ResolveTransitiveAsync(
            index => ShardRoot(redirect.PhysicalTreeId, index), seed, CancellationToken.None);

        Logger.LogInformation(
            "Atomic-write saga {OperationKey}: terminal for shard {ShardIndex} of {PurgedCopyId}, a purged copy, redelivered to shards [{Targets}] of {PhysicalTreeId}.",
            OperationKey,
            shardIndex,
            purgedCopyId,
            string.Join(",", targets),
            redirect.PhysicalTreeId);

        var redelivered = new Task<WalRecord?>[targets.Count];
        for (var i = 0; i < targets.Count; i++)
        {
            redelivered[i] = MarkOneShardAsync(
                redirect.PhysicalTreeId, targets[i], transactionId, committed, committedValues: null, redirect.Map);
        }
        await FlushPendingTerminalsAsync(await Task.WhenAll(redelivered));
        return null;
    }
    /// <summary>
    /// The keys of <paramref name="committedValues"/> that this saga deletes, which are in it as
    /// empty placeholders (issue #6990), or <see langword="null"/> when there are none.
    /// </summary>
    private Dictionary<string, bool>? CarriedDeletes(bool committed, IReadOnlyDictionary<string, byte[]>? committedValues)
    {
        if (!committed || committedValues is null || state.State.EntryDeletes is not { } entryDeletes)
            return null;

        Dictionary<string, bool>? deletes = null;
        var entries = state.State.Entries;
        for (var i = 0; i < entries.Count && i < entryDeletes.Count; i++)
        {
            if (entryDeletes[i] && committedValues.ContainsKey(entries[i].Key))
                (deletes ??= new Dictionary<string, bool>(StringComparer.Ordinal))[entries[i].Key] = true;
        }

        return deletes;
    }

    /// <summary>The CRDT changes that made <paramref name="committedValues"/> (issue #7141), or <see langword="null"/> when there are none.</summary>
    private Dictionary<string, (byte[] Delta, LatticeMergeMode Kind)>? CarriedChanges(bool committed, IReadOnlyDictionary<string, byte[]>? committedValues)
    {
        if (!committed || committedValues is null || state.State.EntryDeltas is not { } deltas)
            return null;

        Dictionary<string, (byte[] Delta, LatticeMergeMode Kind)>? changes = null;
        var entries = state.State.Entries;
        for (var i = 0; i < entries.Count && i < deltas.Count; i++)
        {
            var key = entries[i].Key;
            if (deltas[i] is { } delta && committedValues.ContainsKey(key))
                (changes ??= new(StringComparer.Ordinal))[key] = (delta, state.State.ChangeKinds?.GetValueOrDefault(key) ?? LatticeMergeMode.LwwRegister);
        }

        return changes;
    }

    /// <summary>
    /// Marks one shard with retry. Encapsulates the stale-routing recovery so the
    /// <see cref="BroadcastTerminalsAsync(bool)"/> fan-out body stays
    /// linear. Catches both <see cref="StaleShardRoutingException"/>
    /// (a slot moved between prepare and broadcast) and
    /// <see cref="StaleTreeRoutingException"/> (the tree's physical
    /// alias was swapped, e.g. online resize) and retries the call
    /// against a freshly-resolved owner until success or
    /// <see cref="StaleRoutingRetryBudget"/> elapses. A bounded-attempt
    /// retry was insufficient under reshard storms where many sequential
    /// ShardMap swaps can land between the prepare and broadcast
    /// windows; the wall-clock budget absorbs any reasonable storm and
    /// still terminates with the original stale-routing throw if the
    /// topology never quiesces.
    /// <para>
    /// c2-xxiii: the shard returns the constructed terminal
    /// <see cref="WalRecord"/> rather than appending it to its own WAL
    /// partition - the saga coordinator collects every touched-shard
    /// record from the parallel fan-out and dispatches them as one
    /// batched <see cref="Orleans.Lattice.BPlusTree.Grains.ICommitLogWriter.AppendManyAsync"/> call so
    /// the N serialised single-entry partition transactions collapse
    /// into one per-partition batched transaction. Durability is
    /// preserved: the saga still awaits the batched write before
    /// returning. The returned record is null when no WAL adapter is
    /// registered (single-node / unit-test path) or when the shard
    /// rejected the call before constructing one.
    /// </para>
    /// <para>
    /// A refusal by a copy a resize undo discarded counts the terminal as
    /// delivered and returns null, before any routing refresh: that copy's
    /// batch is discarded with it, so the terminal is never re-sent to the
    /// copy the tree resolves to now (issue #4474). See
    /// <see cref="TerminalCopyWasDiscardedAsync"/>.
    /// </para>
    /// </summary>
    private async Task<WalRecord?> MarkOneShardAsync(
        string physicalTreeId,
        int shardIndex,
        Guid transactionId,
        bool committed,
        IReadOnlyDictionary<string, byte[]>? committedValues,
        ShardMap? passMap = null,
        ValueDeliveries? deliveries = null,
        string[]? replaced = null)
    {
#if LATTICE_DIAG
        DiagSink.Write($"[DIAG broadcast-mark-shard] op={OperationKey} tx={transactionId} shardIndex={shardIndex} committed={committed} subsetKeys=[{(committedValues is null ? "<null>" : string.Join(",", committedValues.Keys))}]");
#endif
        // Stamp the saga's authoritative touched-shard count on the
        // ambient request context so ShardRootGrain.AppendTxTerminalAsync
        // reads it while assembling the terminal LatticeMutation and
        // stamps LatticeMutation.AtomicShardCount. This is the
        // receiver-side cross-cluster atomic-visibility gate: the
        // remote cluster's ApplyTxTerminalAsync holds back the
        // per-tree TxRegistry mark until it has tallied this many
        // distinct source-shard terminal arrivals. The value is read
        // fresh from state.State.TouchedShards.Count each call so
        // late-pass shards observe the post-union count.
        using var shardCountScope = LatticeAtomicShardCountContext.With(state.State.TouchedShards.Count);

        // Stamp the cross-tree operation id + participant set on the
        // ambient so ShardRootGrain.AppendTxTerminalAsync stamps
        // WalRecord.CrossTreeOperationId / CrossTreeParticipants on this
        // tree's terminal records. Only set when this sub-saga belongs to a
        // cross-tree atomic write (ExternalAuthorityKey + persisted
        // participant set present); single-tree saga terminals leave the
        // ambient unset, so the receiver routes them through the legacy
        // single-tree per-shard gate. This is the producer half of the
        // receiver-side cross-tree visibility barrier.
        using var crossTreeScope = LatticeCrossTreeTerminalContext.With(
            state.State.ExternalAuthorityKey,
            state.State.CrossTreeParticipants);

        // The terminal is addressed to a physical shard the saga resolved
        // itself, never routed through the logical alias, so it must not carry a
        // routed-logical stamp inherited from the call that started the saga: a
        // copy an alias swap retained would redirect it, and a terminal re-sent
        // to the new copy under this shard index would land the batch's values
        // on a shard the new copy's map does not route them to (issue #4336).
        RequestContext.Remove(LatticeEventConstants.RoutedLogicalTreeIdRequestContextKey);

        // The catch blocks unconditionally fire so the original
        // stale-routing throw surfaces to the caller once the wall-clock
        // budget elapses; a when-filter on the catch could race against
        // the loop condition and exit silently.
        var deadline = DateTime.UtcNow + StaleRoutingRetryBudget;
        while (true)
        {
            RoutingInfo? purgedCopyRedirect = null;
            try
            {
                var shard = ShardRoot(physicalTreeId, shardIndex);
                // Issue #4522: carry each backstop key's original prepare stamp,
                // only to a shard of the copy the stamps were minted on (see
                // CarriedOriginalStamps). Set here, per delivery, so a re-resolve
                // to another copy and #4475's purged-copy redelivery (which
                // re-enters this method with that copy's id) carry none.
                using var stampScope = LatticeOriginalPrepareStampContext.With(
                    CarriedOriginalStamps(physicalTreeId, committed, committedValues));
                using var deleteScope = LatticeTerminalDeleteContext.With(CarriedDeletes(committed, committedValues));
                using var changeScope = LatticeTerminalChangeContext.With(CarriedChanges(committed, committedValues));
                using var replacedScope = LatticeTerminalReplacedContext.With(replaced);
                if (deliveries is not null && committedValues is { Count: > 0 })
                    return await SendValuesAsync(shard, physicalTreeId, shardIndex, transactionId, committedValues, deliveries);
                return await shard.AppendTxTerminalAsync(
                    transactionId, committed, committedValues,
                    cancellationToken: CancellationToken.None,
                    inlineWalAppend: false);
            }
            catch (StaleShardRoutingException)
            {
                // Slot ownership moved (adaptive shard split). Refresh
                // routing under the same logical tree id and retry against
                // the new owner; AppendTxTerminalAsync is shard-keyed so
                // the refreshed call may resolve to a different physical
                // tree id under online resize.
                if (await TerminalCopyWasDiscardedAsync(physicalTreeId)) return null;
                if (DateTime.UtcNow >= deadline) throw;
            }
            catch (StaleTreeRoutingException)
            {
                // Tree alias swapped mid-saga (online resize). Refresh
                // routing under the same logical tree id and retry against
                // the new physical tree.
                if (await TerminalCopyWasDiscardedAsync(physicalTreeId)) return null;
                if (DateTime.UtcNow >= deadline) throw;
            }
            catch (InvalidOperationException refusal)
            {
                // A copy a resize undo discarded refuses as a deleted tree, and a
                // resize's old copy refuses the same way once it is purged; any
                // other refusal of this kind keeps surfacing as before.
                if (await TerminalCopyWasDiscardedAsync(physicalTreeId)) return null;
                purgedCopyRedirect = await ResolvePurgedTerminalCopyRedirectAsync(
                    physicalTreeId, refusal is LatticeTreePurgedException);
                if (purgedCopyRedirect is null) throw;
            }

            if (purgedCopyRedirect is not null)
            {
                return await RedeliverTerminalFromPurgedCopyAsync(
                    physicalTreeId, shardIndex, transactionId, committed, committedValues, passMap, purgedCopyRedirect);
            }

            var lattice = grainFactory.GetGrain<ILattice>(state.State.TreeId);
            // forceRefresh:true breaks out of any cached-routing spin -
            // see the CaptureShardAsync stale-routing catch for the
            // full rationale (StatelessWorker per-activation cache,
            // private invalidation hooks).
            var refreshed = await lattice.GetRoutingAsync(forceRefresh: true);

            // Re-sending this shard index and this backstop subset to another
            // physical tree is only sound when that tree lays its keys out by
            // the same slots - an online resize's index-for-index copy. An alias
            // swap onto a copy with another map would misplace them, so the
            // terminal stays with the tree the pass was computed for.
            if (passMap is null || refreshed.Map.Slots.AsSpan().SequenceEqual(passMap.Slots))
            {
                physicalTreeId = refreshed.PhysicalTreeId;
            }
        }
    }

    /// <summary>
    /// Dispatches on <see cref="AtomicWriteState.Phase"/> and drives the saga
    /// to a terminal state. Throws the original failure exception (or a
    /// surrogate) after compensation completes.
    /// </summary>
    private async Task RunSagaAsync()
    {
        StampOperationIdContext();
        StampTransactionIdContext();
        StampDeltaContext();
        StampVectorClockContext();
        StampAtomicBatchContext();

        // Phase-attribution instrumentation (c2-xv routing memo).
        // The saga's three internal phases - parallel prepare via
        // ExecutePhaseAsync, terminal-decision write via
        // RecordTerminalDecisionAsync, per-shard terminal broadcast via
        // BroadcastTerminalsAsync - are timed independently so the
        // dashboards can decompose the saga's end-to-end p50 across
        // the three contributors. The c2-xi memo's residual-cost
        // attribution was inconclusive at the single-cluster bench
        // (c2-xv memo, Phase D2-A null result); these histograms
        // close the attribution gap so the next optimisation step
        // targets the actual binding constraint.
        var (sagaTreeTag, sagaWalPartitionsTag, sagaTenantTag) = GetSagaMetricTags();

        var isCommitted = await FollowRecordedDecisionAsync();

        // A saga nobody is waiting on any more does no further forward work.
        if (!isCommitted)
            await RollBackUndecidedIfCallerGoneAsync();

        if (state.State.Phase == AtomicWritePhase.Prepare)
        {
            // Crash before execute was persisted - replay Prepare.
            var entries = state.State.Entries;
            await PrepareAsync(state.State.TreeId, entries);
        }

        if (state.State.Phase == AtomicWritePhase.Execute && !isCommitted)
        {
            var prepareStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                await ExecutePhaseAsync();
            }
            finally
            {
                LatticeMetrics.SagaPrepareDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(prepareStartTicks).TotalMilliseconds,
                    sagaTreeTag,
                    sagaWalPartitionsTag,
                    sagaTenantTag);
            }

            await RebindAcrossAliasSwapAsync();

            // Issue #4689: before any decision - this saga's own or a cross-tree
            // coordinator's - drop the prepares the saga left on every copy it
            // re-bound away from.
            await DiscardAbandonedCopiesAsync();

            // The commit decision is next: the last point at which a saga whose
            // caller has given up can still be rolled back instead.
            await RollBackUndecidedIfCallerGoneAsync();
        }

        if (state.State.Phase == AtomicWritePhase.Compensate)
        {
            // Saga aborted mid-Execute. The prepare-phase writes were
            // stamped IsPrepared=true and bucketed into each leaf's
            // pending-tx map - they are NOT visible to readers, so
            // per-key compensation rolls would be both unnecessary
            // and harmful (a non-prepared rollback write would land
            // as a fresh visible entry that subsequently overlays
            // the pre-saga state once the abort terminal drops the
            // pending bucket on the same leaf).
            //
            // Strict per-tree atomic-visibility: record the abort
            // decision in the per-tree TxRegistry BEFORE fanning out
            // the per-leaf abort terminals. This is the single
            // tree-wide linearization point on the rollback side -
            // any leaf serving a read against this saga's pending
            // bucket between this call and the terminal fan-out
            // resolves to the pre-saga value via the registry, so
            // readers never observe a partial rollback.
            var abortCommitted = DecideSagaCommit(everyParticipantPrepared: false);
            // An aborted saga's prepares on a copy it re-bound away from are
            // never surfaced, but they would otherwise stay stranded there, and
            // once the decision ages out a read of their keys is refused rather
            // than served (issue #4689). Best effort: the abort must proceed.
            await TryDiscardAbandonedCopiesAsync();
            var abortClosure = BeginBroadcastClosure();
            var decisionStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                await RecordTerminalDecisionAsync(committed: abortCommitted);
            }
            finally
            {
                LatticeMetrics.SagaTerminalDecisionDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(decisionStartTicks).TotalMilliseconds,
                    sagaTreeTag,
                    sagaWalPartitionsTag,
                    sagaTenantTag);
            }
            var broadcastStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                await BroadcastTerminalsAsync(committed: abortCommitted, abortClosure);
            }
            finally
            {
                LatticeMetrics.SagaBroadcastDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(broadcastStartTicks).TotalMilliseconds,
                    sagaTreeTag,
                    sagaWalPartitionsTag,
                    sagaTenantTag);
            }
            await CompleteSagaAsync(success: false);
            // Surface the saga's terminal failure as
            // LatticeShuttingDownException when the FailureMessage
            // carries the shutdown-refused sentinel so callers can
            // detect the regime via `is LatticeShuttingDownException`
            // instead of parsing the saga's rollback summary text.
            // Genuine business / storage failures still surface as
            // plain InvalidOperationException, preserving the
            // historical caller contract for non-shutdown failures.
            var failureMessage = state.State.FailureMessage;
            var rollbackSummary =
                $"Atomic write saga for tree '{state.State.TreeId}'{RolledBackVerdict}" +
                (failureMessage ?? "unknown failure");
            if (failureMessage is not null
                && failureMessage.StartsWith(ShutdownRefusedFailurePrefix, StringComparison.Ordinal))
            {
                throw new LatticeShuttingDownException(rollbackSummary);
            }
            throw new InvalidOperationException(rollbackSummary);
        }

        if (state.State.Phase == AtomicWritePhase.Execute && state.State.NextIndex >= state.State.Entries.Count)
        {
            // Every prepare-phase write succeeded.
            //
            // Cross-tree prepare-and-pause: when this saga participates in a
            // cross-tree atomic write (ExternalAuthorityKey set), the per-tree
            // terminal decision is NOT this saga's to make. Register the
            // per-tree registry to delegate this saga's txid to the coordinator
            // and park in Prepared, awaiting FinalizeAsync. Until the
            // coordinator records its single global decision, every leaf
            // reader that dials the registry for this txid resolves to the
            // coordinator's InFlight verdict (invisible = pre-saga), so no
            // partial cross-tree view is ever observable.
            if (state.State.ExternalAuthorityKey is { } authorityKey)
            {
                try
                {
                    await ParkPreparedAsync(authorityKey);
                }
                catch (TxDecisionGateRefusedException fenced) when (fenced.Refusal == TxDecisionGateRefusal.RegistrationFenced)
                {
                    // Issue #4485: a cross-tree-consistent backup set is fencing
                    // this tree's registry, so this sub-saga cannot register.
                    // Retrying the park would hold every sibling participant's
                    // delegation open for the fence's whole life and starve the
                    // set's drain. Roll this sub-saga back instead (the Compensate
                    // path records the abort and drops the staged buckets, then
                    // throws), so it votes Failed and its coordinator aborts.
                    await EnterCompensateAsync(
                        "a cross-tree-consistent backup set capture is fencing this tree's saga decision registry; retry the cross-tree atomic write once the capture completes.");
                    await RunSagaAsync();
                }

                return;
            }

            // Strict per-tree atomic-visibility: record the commit
            // decision in the per-tree TxRegistry BEFORE fanning out
            // the per-leaf commit terminals. This is the single
            // tree-wide linearization point on the commit side - any
            // leaf serving a read against this saga's pending bucket
            // between this call and the terminal fan-out resolves to
            // the prepared (post-saga) value via the registry, so
            // readers never observe a partial commit.
            //
            // A crash between the registry write and the Completed
            // flip leaves the saga in Execute (NextIndex == Entries.Count); reminder-driven re-entry finds the decision
            // (FollowRecordedDecisionAsync), re-runs the registry write
            // (idempotent), re-runs the broadcast (idempotent via
            // the leaf-side recently-terminal dedup), and proceeds
            // to CompleteSagaAsync.
            var commitCommitted = DecideSagaCommit(everyParticipantPrepared: true);

            // The broadcast's split-forward closure does not depend on the
            // decision, so it is resolved while the decision is recorded (issue
            // #6896).
            var commitClosure = BeginBroadcastClosure();
            var decisionStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                await RecordTerminalDecisionAsync(committed: commitCommitted);
            }
            finally
            {
                LatticeMetrics.SagaTerminalDecisionDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(decisionStartTicks).TotalMilliseconds,
                    sagaTreeTag,
                    sagaWalPartitionsTag,
                    sagaTenantTag);
            }
            var broadcastStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                await BroadcastTerminalsAsync(committed: commitCommitted, commitClosure);
            }
            finally
            {
                LatticeMetrics.SagaBroadcastDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(broadcastStartTicks).TotalMilliseconds,
                    sagaTreeTag,
                    sagaWalPartitionsTag,
                    sagaTenantTag);
            }
            await CompleteSagaAsync(success: true);
        }
    }

    /// <summary>
    /// Records the saga's terminal commit/abort decision on the per-tree
    /// <see cref="ITxRegistryGrain"/> before the per-leaf terminal
    /// fan-out begins. The registry write is the single tree-wide
    /// linearization point that delivers strict atomic-visibility:
    /// every leaf reader that sees the saga in its pending bucket
    /// dials back through the registry to resolve the read against the
    /// already-recorded outcome, so the post-fan-out window in which
    /// some leaves have flipped and others have not is invisible to
    /// readers. Idempotent for reminder-driven re-entry after a crash
    /// between the registry write and the saga's Completed flip: a
    /// same-outcome repeat is classified <c>Idempotent</c> by the
    /// registry's write-once guard and mutates nothing, including the
    /// tombstone map.
    /// <para>
    /// That guard is necessary but not by itself sufficient, because it
    /// only holds while the decision is still recorded. Once the saga's
    /// cleanup has forgotten it and the tombstone has been physically
    /// pruned, a repeat would be classified <c>Record</c> and would
    /// resurrect a decision the tree had retired. What rules that out is
    /// ordering, not idempotence: <c>ForgetAsync</c> is only reached
    /// from the cleanup that runs after the <c>Phase = Completed</c>
    /// flip, and re-entry past that flip short-circuits at the top of
    /// the saga entry points before it can reach this method. Do not
    /// weaken either half - the write-once guard alone does not survive
    /// retention expiry, and the ordering alone does not survive a
    /// duplicate delivery inside the live window.
    /// </para>
    /// <para>
    /// Neither argument extends to a <em>replicated</em> terminal. Two of
    /// the three producers of <c>MarkCommittedAsync</c> /
    /// <c>MarkAbortedAsync</c> live on the replication-apply path of a
    /// different grain and are not sequenced behind this saga's
    /// <c>Phase</c> at all, so a peer-originated terminal arriving after
    /// local cleanup is subject to the resurrection case above. That is
    /// the cross-cluster hazard, and it is a property of the apply path,
    /// not of this method.
    /// </para>
    /// </summary>
    private Task RecordTerminalDecisionAsync(bool committed)
    {
        var txid = state.State.TransactionId;
        if (txid == Guid.Empty) return Task.CompletedTask;
        var registry = RegistryFor(state.State.TreeId, txid);
        return TxRegistryWriteRetry.MarkDecisionAsync(registry, txid, committed);
    }

    /// <summary>
    /// Records the decide-by deadline of the caller that has just entered the
    /// saga (<see cref="LatticeSagaDecisionDeadlineContext"/>), replacing any
    /// earlier caller's: a caller re-issuing its operation id waits afresh. A
    /// caller that supplies none imposes none. Persisted with the saga's next
    /// state write.
    /// </summary>
    private void AdoptCallerDecisionDeadline() =>
        state.State.DecideByUtcTicks = LatticeSagaDecisionDeadlineContext.Current ?? 0;

    /// <summary>
    /// Asks the registry, for a saga that this activation has not just prepared, whether its decision is on record: a silo can
    /// stop between that write and the saga's last one. Returns whether the batch is committed. Then it is only delivered.
    /// <para>
    /// It must not be prepared again, although the shard map or the tree's copy may have changed since (issue #7131). A leaf that
    /// its end has not reached would give the old values new stamps, above what was committed after them, and one that has the end
    /// takes no prepare, so the attempts would fail until the batch is rolled back, which the registry refuses. A batch that an
    /// earlier build has left in that state is delivered as well.
    /// </para>
    /// <para>
    /// The registry keeps the decision until the saga is stored as completed, so none on record means that there is none. A
    /// cross-tree sub-saga stores <see cref="AtomicWritePhase.Prepared"/> before its coordinator can decide, and is not asked for.
    /// </para>
    /// </summary>
    private async Task<bool> FollowRecordedDecisionAsync()
    {
        if (_freshPrepareDispatchPending
            || state.State.Phase is not (AtomicWritePhase.Execute or AtomicWritePhase.Compensate)
            || state.State.ExternalAuthorityKey is not null
            || state.State.TransactionId is var txid && txid == Guid.Empty)
        {
            return false;
        }

        switch (await RegistryFor(state.State.TreeId, txid).GetRecordedStatusAsync(txid))
        {
            case TxStatus.Committed:
                // Stored with the completion. Until then every resume asks again.
                state.State.Phase = AtomicWritePhase.Execute;
                state.State.NextIndex = state.State.Entries.Count;
                state.State.FailureMessage = null;
                state.State.RetriesOnCurrentStep = 0;
                return true;
            case TxStatus.Aborted when state.State.Phase == AtomicWritePhase.Execute:
                await EnterCompensateAsync("its abort was recorded before the batch was resumed.");
                return false;
            default:
                return false;
        }
    }

    /// <summary>
    /// Rolls the saga back - pivots it to <see cref="AtomicWritePhase.Compensate"/> -
    /// when it has not yet recorded a commit decision and nobody is waiting on
    /// it any more: the deadline of the caller that last entered it
    /// (<see cref="AtomicWriteState.DecideByUtcTicks"/>) has passed. That covers
    /// a resume from the keepalive reminder too, which first fires a minute
    /// after the caller entered - past any deadline a caller supplies. A saga
    /// whose caller supplied no deadline is never rolled back here.
    /// <para>
    /// A saga's caller can be answered with a failure while the saga goes on:
    /// its call timed out, or the silo it called through re-issued the saga
    /// after a transient fault. Committing then makes the batch visible after
    /// writes the caller issued once it had been told the batch failed, so a
    /// later batch reads back at this one's older values. Rolling back keeps
    /// the failure the caller saw true. A saga that already recorded its commit
    /// (a crash between the decision and completion) is left to finish: the
    /// decision made the batch visible, and the saga only delivers it. A
    /// cross-tree sub-saga is never rolled back here, because its commit
    /// decision belongs to its coordinator.
    /// </para>
    /// </summary>
    private async Task RollBackUndecidedIfCallerGoneAsync()
    {
        if (state.State.Phase is not (AtomicWritePhase.Prepare or AtomicWritePhase.Execute))
            return;
        if (state.State.ExternalAuthorityKey is not null)
            return;

        var deadline = state.State.DecideByUtcTicks;
        if (deadline <= 0 || DateTime.UtcNow.Ticks <= deadline)
            return;

        var txid = state.State.TransactionId;
        if (txid != Guid.Empty
            && await RegistryFor(state.State.TreeId, txid).GetRecordedStatusAsync(txid) == TxStatus.Committed)
        {
            return;
        }

        var reason = $"its commit decision was due by {new DateTime(deadline, DateTimeKind.Utc):O} for the caller waiting on it";
        var prevPhase = state.State.Phase;
        var prevFailureMessage = state.State.FailureMessage;
        var prevRetriesOnCurrentStep = state.State.RetriesOnCurrentStep;
        state.State.Phase = AtomicWritePhase.Compensate;
        state.State.FailureMessage =
            $"the batch was not committed because {reason}; it is rolled back so that it cannot become visible after writes issued once its caller was answered.";
        state.State.RetriesOnCurrentStep = 0;
        try
        {
            await WriteSagaStateAsync("caller-gone-to-compensate");
        }
        catch
        {
            state.State.Phase = prevPhase;
            state.State.FailureMessage = prevFailureMessage;
            state.State.RetriesOnCurrentStep = prevRetriesOnCurrentStep;
            throw;
        }

        Logger.LogInformation(
            "Atomic-write saga {OperationKey}: rolled back because {Reason}.",
            OperationKey, reason);
    }

    /// <summary>
    /// Moves an executed-but-undecided saga to
    /// <see cref="AtomicWritePhase.Compensate"/> with <paramref name="reason"/> as
    /// its failure message and persists the move, restoring the prior phase if
    /// the persist fails. The caller then drives the Compensate path.
    /// </summary>
    private async Task EnterCompensateAsync(string reason)
    {
        var prevPhase = state.State.Phase;
        var prevFailureMessage = state.State.FailureMessage;
        var prevRetriesOnCurrentStep = state.State.RetriesOnCurrentStep;
        state.State.Phase = AtomicWritePhase.Compensate;
        state.State.FailureMessage = reason;
        state.State.RetriesOnCurrentStep = 0;
        try
        {
            await WriteSagaStateAsync("park-fenced-to-compensate");
        }
        catch
        {
            state.State.Phase = prevPhase;
            state.State.FailureMessage = prevFailureMessage;
            state.State.RetriesOnCurrentStep = prevRetriesOnCurrentStep;
            throw;
        }

        Logger.LogInformation(
            "Atomic-write saga {OperationKey}: rolled back because {Reason}",
            OperationKey, reason);
    }

    /// <summary>
    /// Resolves the saga's terminal commit-vs-abort verdict through the proven
    /// <see cref="SagaCoordinatorCore"/>, so the decision that gates
    /// <see cref="RecordTerminalDecisionAsync"/> and
    /// <see cref="BroadcastTerminalsAsync"/> is the model-checked one rather than
    /// an inline boolean. Every distinct touched shard is a prepare participant:
    /// a fully-prepared execute phase means every participant acked (the core
    /// returns <see cref="SagaDecision.Commit"/>), and a pivot to compensate
    /// means at least one participant failed to prepare (a nack), so the core
    /// returns <see cref="SagaDecision.Abort"/>. The per-participant space is
    /// exercised exhaustively by the Coyote saga model; production feeds the
    /// aggregate execute-phase outcome the batched prepare fan-out collapses to.
    /// </summary>
    /// <param name="everyParticipantPrepared">
    /// <see langword="true"/> when the execute phase prepared every entry (the
    /// saga reached <see cref="AtomicWritePhase.Execute"/> with all writes
    /// staged); <see langword="false"/> when it pivoted to
    /// <see cref="AtomicWritePhase.Compensate"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when the core decides the saga must commit,
    /// otherwise <see langword="false"/> (abort).
    /// </returns>
    private bool DecideSagaCommit(bool everyParticipantPrepared)
    {
        // One participant per distinct touched shard; a real saga always touches
        // at least one shard, so clamp to a single participant for the degenerate
        // (empty touched-shard) case rather than let the core's vacuous-commit
        // path decide over an empty set.
        var participantCount = state.State.TouchedShards is { Count: > 0 } touched
            ? touched.Count
            : 1;

        // stackalloc keeps the decision allocation-free for the common small
        // fan-out; the array fallback guards a pathologically wide saga.
        const int stackThreshold = 64;
        Span<SagaParticipantOutcome> outcomes = participantCount <= stackThreshold
            ? stackalloc SagaParticipantOutcome[stackThreshold].Slice(0, participantCount)
            : new SagaParticipantOutcome[participantCount];

        for (var i = 0; i < participantCount; i++)
        {
            // On a compensate pivot the batched prepare failed as a whole; record
            // one participant's failure (nack) so the core's single-failure-aborts
            // rule fires, and ack the rest. On success every participant acked.
            var vote = everyParticipantPrepared
                ? SagaParticipantOutcome.PreparedAck
                : i == 0
                    ? SagaParticipantOutcome.PreparedNack
                    : SagaParticipantOutcome.PreparedAck;
            SagaCoordinatorCore.OnParticipantResult(outcomes, i, vote);
        }

        // Test-only trace seam: one static load and a null test when unused.
        AtomicCommitTrace.SinkForTest?.OnPrepareResolved(
            state.State.TreeId, state.State.TransactionId, state.State.Entries, everyParticipantPrepared);

        return SagaCoordinatorCore.Decide(outcomes) == SagaDecision.Commit;
    }

    /// <summary>
    /// The routing <see cref="RebindAcrossAliasSwapAsync"/> resolved immediately
    /// before the commit decision, handed to the broadcast that follows so its
    /// drift correction does not resolve routing a second time. Consumed once.
    /// </summary>
    private RoutingInfo? _preDecisionRouting;

    /// <summary>
    /// Keeps a committed batch on one physical copy across an alias swap (issue
    /// #4336). Called once Execute has dispatched every prepared write and
    /// before the commit decision is recorded: when the logical tree no longer
    /// resolves to the copy the prepared writes were bound to, the batch is
    /// re-bound to the copy it resolves to now and Execute re-run, so every
    /// prepared write sits on the copy the decision then makes visible. Re-running
    /// a prepared write is idempotent at the leaf. A swap after the decision is
    /// handled by the broadcast, which then delivers the terminals to the bound
    /// copy. Bounded by the stale-routing wall-clock budget so a tree whose
    /// routing never settles still terminates.
    /// </summary>
    private async Task RebindAcrossAliasSwapAsync()
    {
        var deadline = DateTime.UtcNow + StaleRoutingRetryBudget;
        _preDecisionRouting = null;
        while (true)
        {
            if (state.State.Phase != AtomicWritePhase.Execute
                || state.State.NextIndex < state.State.Entries.Count
                || state.State.BoundPhysicalTreeId is not { } bound)
            {
                return;
            }

            var routing = await grainFactory.GetGrain<ILattice>(state.State.TreeId)
                .GetRoutingAsync(forceRefresh: true);
            if (SagaCopyBinding.BeforeDecision(bound, routing.PhysicalTreeId, boundMirrorDestination: null)
                == SagaCopyBindingVerdict.Commit)
            {
                if (state.State.RoutingEpoch != routing.Map.Version)
                {
                    if (DateTime.UtcNow >= deadline)
                    {
                        throw new InvalidOperationException(
                            $"Atomic-write saga {OperationKey} could not commit because the shard-map routing epoch kept changing.");
                    }

                    await RefreshRoutingSnapshotAsync(routing);
                    await ExecutePhaseAsync();
                    continue;
                }

                // The broadcast's drift correction reuses this resolve rather than
                // paying a second one. A cross-tree sub-saga parks instead and
                // broadcasts later, against routing it resolves then.
                if (state.State.ExternalAuthorityKey is null)
                {
                    _preDecisionRouting = routing;
                }

                return;
            }

            if (DateTime.UtcNow >= deadline)
            {
                throw new InvalidOperationException(
                    $"Atomic-write saga {OperationKey} could not commit because the physical tree routing kept changing.");
            }

            // The tree moved; only now ask the bound copy where it mirrors, since
            // that is a call to one of its shards.
            if (SagaCopyBinding.BeforeDecision(bound, routing.PhysicalTreeId, await BoundCopyMirrorDestinationAsync(bound))
                == SagaCopyBindingVerdict.StayBound)
            {
                // An online resize moved the tree off the bound copy, which still
                // mirrors everything it takes into the copy the tree moved to.
                // Staying bound commits the batch whole on both copies; re-binding
                // would leave its prepares orphaned on the old copy, where a
                // resize undo would expose them (issue #4369). The broadcast
                // delivers the terminals to the bound copy, which mirrors them.
                return;
            }

            // The touched shards were indices of the bound copy; the new copy is
            // addressed by its own map.
            var prevBound = state.State.BoundPhysicalTreeId;
            await RebindToAsync(routing);

            Logger.LogInformation(
                "Atomic-write saga {OperationKey}: tree {TreeId} moved from physical tree {Previous} to {Current} before the commit decision; re-dispatching the batch onto the new tree.",
                OperationKey, state.State.TreeId, prevBound, routing.PhysicalTreeId);
            await ExecutePhaseAsync();
        }
    }

    /// <summary>
    /// The most times one execute-phase dispatch follows its bound copy to
    /// another one (issue #4358) before the move is treated as an ordinary batch
    /// failure, so a tree whose alias never settles still reaches a decision.
    /// </summary>
    private const int MaxBindingMovesPerDispatch = 3;

    /// <summary>
    /// The copy the bound copy mirrors every mutation it takes into - the
    /// destination of an online resize whose source it is (issue #4369) - or
    /// <see langword="null"/> when it mirrors nowhere. Asked of one shard the
    /// batch touched; every shard of a resize source mirrors to the same
    /// destination. A failed probe answers <see langword="null"/>, so the saga
    /// re-binds as it would without one.
    /// </summary>
    private async Task<string?> BoundCopyMirrorDestinationAsync(string bound)
    {
        var shardIndex = state.State.TouchedShards is { Count: > 0 } touched ? touched[0] : 0;
        try
        {
            return await ShardRoot(bound, shardIndex)
                .GetMirrorDestinationAsync();
        }
        catch (Exception ex) when (!GrainStateWriteFaults.IsTranslatedConflict(ex))
        {
            Logger.LogDebug(ex,
                "Atomic-write saga {OperationKey}: could not ask bound copy {Bound} where it mirrors; re-binding instead.",
                OperationKey, bound);
            return null;
        }
    }

    /// <summary>
    /// Called when the routing tier refused the prepared batch because the
    /// logical tree no longer resolves to the bound copy (issue #4358). Resolves
    /// the routing afresh and applies <see cref="SagaCopyBinding.AfterRefusal"/>:
    /// when the tree has moved to a copy the bound copy mirrors into, the saga
    /// stays bound and the dispatch is retried, which the routing tier then places
    /// on the bound copy (issue #4454) - re-binding part way would leave the
    /// prepares already taken on the bound copy for a resize undo to re-expose;
    /// otherwise the saga re-binds to the copy the tree resolves to now so the
    /// batch is re-dispatched there. Returns <see langword="false"/> when the
    /// fresh routing still names the bound copy, leaving the failure to the
    /// ordinary retry path.
    /// </summary>
    private async Task<bool> TryRebindToResolvedCopyAsync()
    {
        RoutingInfo routing;
        try
        {
            routing = await grainFactory.GetGrain<ILattice>(state.State.TreeId)
                .GetRoutingAsync(forceRefresh: true);
            var bound = state.State.BoundPhysicalTreeId!;
            if (string.Equals(routing.PhysicalTreeId, bound, StringComparison.Ordinal))
            {
                return false;
            }

            if (SagaCopyBinding.AfterRefusal(bound, routing.PhysicalTreeId, await BoundCopyMirrorDestinationAsync(bound))
                == SagaCopyBindingVerdict.StayBound)
            {
                Logger.LogInformation(
                    "Atomic-write saga {OperationKey}: tree {TreeId} moved from physical tree {Bound} to {Current}, which the bound copy mirrors into, while its batch was being dispatched; staying bound and dispatching the rest onto the bound copy.",
                    OperationKey, state.State.TreeId, bound, routing.PhysicalTreeId);
                return true;
            }

            var prevBound = state.State.BoundPhysicalTreeId;
            await RebindToAsync(routing);
            Logger.LogInformation(
                "Atomic-write saga {OperationKey}: tree {TreeId} moved from physical tree {Previous} to {Current} while its batch was being dispatched; re-dispatching the batch onto the new tree.",
                OperationKey, state.State.TreeId, prevBound, routing.PhysicalTreeId);
            return true;
        }
        catch (Exception ex) when (!GrainStateWriteFaults.IsTranslatedConflict(ex))
        {
            // A failed resolve or re-bind persist leaves the binding as it was
            // (RebindToAsync reverts it); the refusal then takes the ordinary
            // retry path, so this follow-up never escapes the execute phase
            // with the saga still staged.
            Logger.LogWarning(ex,
                "Atomic-write saga {OperationKey}: could not re-bind after its bound copy moved; retrying the batch.",
                OperationKey);
            return false;
        }
    }

    /// <summary>
    /// Binds a saga resumed from state persisted before the binding existed to
    /// the copy the tree resolves to now, before it dispatches, so its batch is
    /// held to one copy like any other (issue #4358). The dispatch position and
    /// the touched shards already recorded are kept, since an earlier attempt
    /// may have prepared on them. Held in memory only: the dispatch's own
    /// checkpoint persists it, and a saga that stops before then binds afresh.
    /// </summary>
    private async Task BindUnboundSagaAsync()
    {
        RoutingInfo routing;
        try
        {
            routing = await grainFactory.GetGrain<ILattice>(state.State.TreeId)
                .GetRoutingAsync(forceRefresh: true);
        }
        catch (Exception ex)
        {
            // Unbound, the dispatch behaves as it did before the binding existed.
            Logger.LogWarning(ex,
                "Atomic-write saga {OperationKey}: could not resolve a copy to bind its resumed batch to; dispatching it unbound.",
                OperationKey);
            return;
        }

        await CaptureUnboundRoutingSnapshotAsync(routing);
    }

    private async Task CaptureUnboundRoutingSnapshotAsync(RoutingInfo routing)
    {
        var touched = new SortedSet<int>(state.State.TouchedShards);
        foreach (var entry in state.State.Entries)
        {
            touched.Add(routing.Map.Resolve(entry.Key));
        }

        var walPartitions = await ResolveWalPartitionsAsync(routing, state.State.Entries);
        state.State.TouchedShards = [.. touched];
        state.State.BoundPhysicalTreeId = routing.PhysicalTreeId;
        state.State.RoutingEpoch = routing.Map.Version;
        state.State.WalPartitions = walPartitions;
    }

    /// <summary>
    /// Re-binds the saga's prepared batch to <paramref name="routing"/>'s physical
    /// tree: every entry is re-dispatched from the start, and the touched shards
    /// become the owners under that tree's own map. Persisted before any
    /// re-dispatch, and reverted in memory if the persist fails.
    /// </summary>
    private async Task RebindToAsync(RoutingInfo routing)
    {
        var touched = new SortedSet<int>();
        foreach (var entry in state.State.Entries)
        {
            touched.Add(routing.Map.Resolve(entry.Key));
        }

        var prevBound = state.State.BoundPhysicalTreeId;
        var prevNextIndex = state.State.NextIndex;
        var prevTouchedShards = state.State.TouchedShards;
        var prevRetries = state.State.RetriesOnCurrentStep;
        var prevAbandoned = state.State.AbandonedCopyShards;
        var prevRoutingEpoch = state.State.RoutingEpoch;
        var prevWalPartitions = state.State.WalPartitions;
        var walPartitions = await ResolveWalPartitionsAsync(routing, state.State.Entries);
        state.State.AbandonedCopyShards = SagaAbandonedCopies.Record(
            prevAbandoned, prevBound, prevTouchedShards, routing.PhysicalTreeId);
        state.State.BoundPhysicalTreeId = routing.PhysicalTreeId;
        state.State.RoutingEpoch = routing.Map.Version;
        state.State.WalPartitions = walPartitions;
        state.State.NextIndex = 0;
        state.State.TouchedShards = [.. touched];
        state.State.RetriesOnCurrentStep = 0;
        try
        {
            await WriteSagaStateAsync("execute-rebind");
        }
        catch
        {
            state.State.BoundPhysicalTreeId = prevBound;
            state.State.NextIndex = prevNextIndex;
            state.State.TouchedShards = prevTouchedShards;
            state.State.RetriesOnCurrentStep = prevRetries;
            state.State.AbandonedCopyShards = prevAbandoned;
            state.State.RoutingEpoch = prevRoutingEpoch;
            state.State.WalPartitions = prevWalPartitions;
            throw;
        }
    }

    /// <summary>
    /// Refreshes the persisted route snapshot on the same physical copy. Old
    /// shard owners remain participants because they may still hold prepared
    /// writes; the batch is re-dispatched against the new map before a decision.
    /// </summary>
    private async Task RefreshRoutingSnapshotAsync(RoutingInfo routing)
    {
        var touched = new SortedSet<int>(state.State.TouchedShards);
        foreach (var entry in state.State.Entries)
        {
            touched.Add(routing.Map.Resolve(entry.Key));
        }

        var prevBound = state.State.BoundPhysicalTreeId;
        var prevNextIndex = state.State.NextIndex;
        var prevTouchedShards = state.State.TouchedShards;
        var prevRetries = state.State.RetriesOnCurrentStep;
        var prevRoutingEpoch = state.State.RoutingEpoch;
        var prevWalPartitions = state.State.WalPartitions;
        var walPartitions = await ResolveWalPartitionsAsync(routing, state.State.Entries);
        state.State.BoundPhysicalTreeId = routing.PhysicalTreeId;
        state.State.NextIndex = 0;
        state.State.TouchedShards = [.. touched];
        state.State.RetriesOnCurrentStep = 0;
        state.State.RoutingEpoch = routing.Map.Version;
        state.State.WalPartitions = walPartitions;
        try
        {
            await WriteSagaStateAsync("execute-routing-refresh");
        }
        catch
        {
            state.State.BoundPhysicalTreeId = prevBound;
            state.State.NextIndex = prevNextIndex;
            state.State.TouchedShards = prevTouchedShards;
            state.State.RetriesOnCurrentStep = prevRetries;
            state.State.RoutingEpoch = prevRoutingEpoch;
            state.State.WalPartitions = prevWalPartitions;
            throw;
        }
    }

    private async ValueTask<List<int>> ResolveWalPartitionsAsync(
        RoutingInfo routing,
        IReadOnlyList<KeyValuePair<string, byte[]>> entries)
    {
        var resolver = GrainContext.ActivationServices?.GetService<LatticeOptionsResolver>();
        var partitionCount = resolver is not null
            ? await resolver.GetWalPartitionsAsync(routing.PhysicalTreeId)
            : optionsMonitor.Get(routing.PhysicalTreeId).WalPartitions;
        var partitionSet = new bool[partitionCount];
        foreach (var entry in entries)
        {
            partitionSet[WalPartitionHash.Compute(entry.Key, partitionCount)] = true;
        }

        var partitions = new List<int>(Math.Min(entries.Count, partitionCount));
        for (var partition = 0; partition < partitionSet.Length; partition++)
        {
            if (partitionSet[partition])
            {
                partitions.Add(partition);
            }
        }
        return partitions;
    }

    /// <summary>
    /// Applies every entry in <see cref="State.AtomicWriteState.Entries"/>
    /// from <see cref="State.AtomicWriteState.NextIndex"/> onward. Under
    /// Phase D step D1 (c2-viii memo): the historically-sequential
    /// per-key loop becomes a bounded-parallelism fan-out under
    /// <c>Task.WhenAll</c>, capped at the tree's
    /// <see cref="LatticeOptions.WalPartitions"/> (so the fan-out
    /// matches the WAL partition count by construction and never
    /// over-saturates the per-partition pipeline). Same-key chaining
    /// is unnecessary because <see cref="ValidateInputs"/> guarantees
    /// the batch contains no duplicate keys; the prepare-time
    /// <see cref="LatticePreparedContext"/> scope still applies to
    /// every parallel write so the leaf pending-tx map keys correctly
    /// and atomic-visibility is preserved by the per-tree
    /// <see cref="ITxRegistryGrain"/> linearization point invoked
    /// after the fan-out completes (see <see cref="RunSagaAsync"/>).
    /// <para>
    /// Crash-recovery: the per-key checkpoint that previously advanced
    /// <see cref="State.AtomicWriteState.NextIndex"/> after every
    /// committed key is replaced with a single post-fan-out persist
    /// (set to <see cref="State.AtomicWriteState.Entries"/>.Count when
    /// the whole batch succeeds, or rolled back via Class-B revert
    /// when the persist throws). A crash mid-fan-out leaves
    /// <c>NextIndex</c> at its pre-batch value; reactivation re-runs
    /// every entry. Re-running prepared writes is idempotent at the
    /// leaf - <c>AddPreparedMutation</c> merges via
    /// <c>LwwValue.Merge</c> on duplicate <c>(transactionId, key)</c>
    /// pairs and the saga's terminal <c>MarkCommittedAsync</c> is the
    /// single visibility gate, so a re-run produces a bit-identical
    /// post-saga state.
    /// </para>
    /// <para>
    /// Retry semantics: <see cref="MaxRetriesPerStep"/> is reinterpreted
    /// as a per-batch retry budget rather than per-key. On any task's
    /// failure the whole unwritten remainder is re-attempted; on
    /// budget exhaustion the saga pivots to Compensate exactly as the
    /// pre-c2-viii sequential loop did.
    /// </para>
    /// </summary>
    private async Task ExecutePhaseAsync()
    {
        var lattice = grainFactory.GetGrain<ILattice>(state.State.TreeId);
        var preparedDispatch = PreparedDispatchFor(lattice);
#if LATTICE_DIAG
        var swPhase = System.Diagnostics.Stopwatch.StartNew();
        DiagSink.Write($"[DIAG saga-execute-phase-enter] op={OperationKey} tree={state.State.TreeId} nextIndex={state.State.NextIndex} totalEntries={state.State.Entries.Count} retriesOnCurrentStep={state.State.RetriesOnCurrentStep}");
#endif

        // Phase A horizontal-scaling diagnostic: publish the saga's
        // fan-out size once per execute-phase entry (regardless of
        // whether the activation later compensates or completes),
        // tagged by tree only.
        //
        // Tags are sourced from the per-activation cache populated by
        // RunSagaAsync so we do not re-allocate the KeyValuePair pair
        // (and re-box the WalPartitions int) on every saga.
        var (sagaTreeTag, sagaWalPartitionsTag, sagaTenantTag) = GetSagaMetricTags();
        LatticeMetrics.SagaFanoutSize.Record(state.State.Entries.Count, sagaTreeTag, sagaWalPartitionsTag, sagaTenantTag);

        // Phase D1b (c2-ix memo): collapse the D1 per-key
        // Task.WhenAll-of-N-SetAsync fan-out into a single
        // ILattice.SetManyAsync call per batch. The leaf's
        // CommitSetManyAsync now handles isPrepared=true via
        // AddPreparedMutation after a single
        // ICommitLogWriter.AppendManyAsync dispatch per partition;
        // D1's phase-A data showed each per-key SetAsync dispatched
        // as a size-1 WAL batch with wal.append.in_flight=0 throughout,
        // so the saga was paying N WAL round-trips when one would do.
        //
        // Per-entry global index preservation across shard bucketing:
        // LatticeGrain.SetManyAsync re-groups the saga's flat entry
        // list into per-shard buckets and dispatches one
        // IShardRootGrain.SetManyAsync per shard. Bucket-local
        // position no longer equals saga-global position, so the leaf
        // cannot stamp AtomicBatchIndex as BaseIndex + bucketLocal
        // alone - that would produce 4 records all stamped "index 0
        // of size 4" when the 4 saga keys hash to 4 different shards
        // and break receiver-side cross-cluster atomic visibility.
        // The saga therefore stamps an additional `key -> globalIndex`
        // map alongside the (Size, BaseIndex) pair via the
        // LatticeAtomicBatchContext.With(batch, indexMap) overload;
        // the leaf's CommitSetManyAsync looks each entry's key up in
        // the map to recover its saga-global index regardless of how
        // SetManyAsync routed the entries to leaves.
        //
        // Crash-recovery: the per-key checkpoint that previously
        // advanced NextIndex after every committed key was replaced
        // in D1 with a single post-batch persist; D1b keeps the same
        // semantics (set NextIndex to Entries.Count when the whole
        // batch succeeds, Class-B revert on persist throw). A crash
        // mid-batch leaves NextIndex at its pre-batch value;
        // reactivation re-runs every entry. Re-running prepared
        // writes is idempotent at the leaf - AddPreparedMutation
        // merges via LwwValue.Merge on duplicate (transactionId, key)
        // pairs and the saga's terminal MarkCommittedAsync is the
        // single visibility gate.
        //
        // Retry semantics: MaxRetriesPerStep is the per-batch retry
        // budget (carried forward from D1). On batch failure the
        // whole unwritten remainder is re-attempted; on budget
        // exhaustion the saga pivots to Compensate exactly as the
        // pre-c2-viii sequential loop did.
        using (LatticePreparedContext.BeginScope())
        {
            var bindingMoves = 0;
            const int MaxQuiesceRoutingChanges = 3;
            var quiesceRoutingChanges = 0;
            if (state.State.BoundPhysicalTreeId is null
                && state.State.NextIndex < state.State.Entries.Count)
            {
                await BindUnboundSagaAsync().ConfigureAwait(true);
            }
            else if (state.State.NextIndex < state.State.Entries.Count
                && state.State.BoundPhysicalTreeId is { } bound)
            {
                var routing = await lattice.GetRoutingAsync(forceRefresh: true);
                if (string.Equals(routing.PhysicalTreeId, bound, StringComparison.Ordinal)
                    && (state.State.RoutingEpoch != routing.Map.Version
                        || state.State.WalPartitions.Count == 0))
                {
                    await RefreshRoutingSnapshotAsync(routing).ConfigureAwait(true);
                }
            }
            await EnsureParticipantRowAsync();

            while (state.State.NextIndex < state.State.Entries.Count)
            {
                var startIndex = state.State.NextIndex;
                var totalEntries = state.State.Entries.Count;
                var remaining = totalEntries - startIndex;

#if LATTICE_DIAG
                var swBatch = System.Diagnostics.Stopwatch.StartNew();
                DiagSink.Write($"[DIAG saga-execute-batch-enter] op={OperationKey} tree={state.State.TreeId} startIndex={startIndex} totalEntries={totalEntries} retries={state.State.RetriesOnCurrentStep}");
#endif

                // Build the per-batch entry slice plus a parallel
                // key -> globalIndex map. The slice covers every
                // unwritten entry; the indexMap lets the leaf-side
                // batched commit path stamp each per-entry WAL record
                // with its true saga-global AtomicBatchIndex regardless
                // of which shard's bucket the entry ends up in after
                // LatticeGrain.SetManyAsync's shard-bucketing fan-out.
                var slice = new List<KeyValuePair<string, byte[]>>(remaining);
                var indexMap = new Dictionary<string, int>(remaining);
                // Per-entry author-delta map (key -> deltaBytes), built only
                // when the saga persisted per-entry deltas (flag-CRDT
                // membership rows riding a cross-tree atomic write). Aligned
                // 1:1 with Entries by global index; null slots (plain LWW
                // value writes, the common case) are skipped so a value-only
                // batch produces a null map and the leaf publish helpers fall
                // back to the saga-wide delta carry exactly as before.
                Dictionary<string, byte[]>? deltaMap = null;
                var entryDeltas = state.State.EntryDeltas;
                // Per-entry delete set (keys), built only when the saga
                // persisted per-entry deletes (a mixed set+delete atomic
                // batch). The leaf-side batched commit path looks each key up
                // in this set and stages a prepared tombstone instead of a
                // prepared value write; an all-upsert batch leaves it null so
                // every entry stages as a value set exactly as before.
                HashSet<string>? deleteSet = null;
                var entryDeletes = state.State.EntryDeletes;
                for (var i = startIndex; i < totalEntries; i++)
                {
                    var entry = state.State.Entries[i];
                    slice.Add(entry);
                    indexMap[entry.Key] = i;
                    if (entryDeltas is not null
                        && i < entryDeltas.Count
                        && entryDeltas[i] is { } perEntryDelta)
                    {
                        (deltaMap ??= new Dictionary<string, byte[]>(remaining, StringComparer.Ordinal))[entry.Key] = perEntryDelta;
                    }
                    if (entryDeletes is not null
                        && i < entryDeletes.Count
                        && entryDeletes[i])
                    {
                        (deleteSet ??= new HashSet<string>(remaining, StringComparer.Ordinal)).Add(entry.Key);
                    }
                }

                Exception? batchFailure = null;
                PrefetchedClosure? readBackClosure = null;
                PreparedDispatchReport? reported = null;
                var reportStamps = false;
                var batchStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
                try
                {
                    // Quiesce-on-Saturated saga gate. It checks the
                    // captured partitions when partition-scoped
                    // signaling is available, otherwise the
                    // tree-wide fallback, and parks on the selected
                    // signal's WaitForHealthyAsync up to
                    // min(MaxSagaQuiesceWait, perTree.WalAppendDispatchTimeout)
                    // before dispatching the batched SetManyAsync.
                    // The pre-saga-quiesce-gate budget was a fixed 5
                    // seconds, which was too short to span the
                    // typical 409-Conflict burst recovery window
                    // (1-10 s) and amplified the regime via saga-
                    // side retries.
                    // Returns StillSaturated when the budget elapsed
                    // with the tree still Saturated; in that case
                    // refuse with LatticeSaturatedException instead
                    // of re-dispatching the same RowKeys into a
                    // still-throttled account (the single-account
                    // 409-Conflict amplification regime documented
                    // in benchmark/azure-throughput/throughput.md
                    // section 32). The batchFailure catch below
                    // records it and the saturation fast-path then
                    // skips both the retry and the compensate-pivot:
                    // it leaves the saga's persisted state at Execute
                    // with the current NextIndex and rethrows
                    // LatticeSaturatedException, so the caller backs
                    // off and re-issues the saga (same operationId)
                    // to resume - far cheaper than a re-dispatched
                    // batched SetManyAsync against a throttled
                    // account. A map-epoch change during recovery
                    // refreshes the snapshot and participant set
                    // before retrying; repeated changes are bounded
                    // and fail before dispatch or a commit decision.
                    var quiesceOutcome = await QuiesceOnSaturatedAsync(state.State.TreeId).ConfigureAwait(true);
                    if (quiesceOutcome == SagaQuiesceOutcome.RoutingChanged)
                    {
                        await EnsureParticipantRowAsync().ConfigureAwait(true);
                        if (++quiesceRoutingChanges > MaxQuiesceRoutingChanges)
                        {
                            break;
                        }
                        continue;
                    }
                    else if (quiesceOutcome == SagaQuiesceOutcome.StillSaturated)
                    {
                        LatticeMetrics.RecordSaturationRefusal(state.State.TreeId, LatticeSaturationSource.AtomicWriteSaga);
                        throw new LatticeSaturatedException(
                            $"Atomic-write saga {OperationKey} refused batch dispatch: the per-tree saturation signal stayed Saturated beyond the saga quiesce budget. The caller should back off and retry the saga once the signal returns to Healthy; re-dispatching now would amplify the storage-side back-pressure.",
                                                        state.State.TreeId,
                                                        LatticeSaturationSource.AtomicWriteSaga);
                    }

                    // Phase D1c (post-c2-xi): restored the single-call
                    // shape of D1 - one ILattice.SetManyAsync covering
                    // the whole unwritten slice. The shard-bucketing
                    // fan-out inside LatticeGrain.SetManyAsync runs
                    // cross-leaf calls in parallel via Task.WhenAll,
                    // giving the saga back its concurrent per-shard
                    // dispatch. D1b's per-shard SERIAL dispatch -
                    // installed as the load-bearing fix for the
                    // changefeed's HLC-cursor inversion-drop bug - is
                    // no longer required because the changefeed cursor
                    // is now per-partition WAL offset, which IS
                    // monotonic per partition by construction (offsets
                    // are assigned under the WAL grain activation's
                    // lock at append time). The HLC ordering of WAL
                    // records may still interleave across leaves, but
                    // the consume-side filter no longer drops entries
                    // by HLC, so cross-leaf HLC interleaving is benign.
                    //
                    // The (Size, BaseIndex) + key->globalIndex ambient
                    // remains required: LatticeGrain.SetManyAsync still
                    // buckets entries by shard, and the leaf-side
                    // CommitSetManyAsync needs the index map to stamp
                    // each per-entry WAL record's AtomicBatchIndex
                    // from the saga's global slot (bucket-local
                    // position does not equal saga-global position).
                    // Issue #6900: the first dispatch after a fresh prepare takes
                    // each key's original prepare stamp from the prepares' own
                    // answers. Any other dispatch reads them back, and only then is
                    // the read-back's split-forward closure resolved, alongside the
                    // dispatch it does not depend on (issue #6896).
                    reportStamps = TakeFreshPrepareDispatch(startIndex, preparedDispatch);
                    if (!reportStamps)
                        readBackClosure = BeginReadBackClosure();
                    using (LatticeAtomicBatchContext.With(
                        (state.State.AtomicBatchSize, startIndex),
                        indexMap,
                        deltaMap,
                        deleteSet))
                    using (LatticeStagedKindContext.With(deltaMap is null ? null : state.State.ChangeKinds))
                    using (deleteSet is null || !TakesDeletesAsChanges ? null : LatticeDeletesAsChangesContext.Ask())
                    {
                        // The saga's per-batch write leg is system-origin
                        // infrastructure: the caller was already authorized per
                        // key up front at the public SetManyAtomic* / cross-tree
                        // entry point before this saga was dispatched. Enter a
                        // system-origin scope so the enforcement point at the
                        // target LatticeGrain.SetManyAsync bypasses re-authorizing
                        // this internal leg (which runs without the caller's
                        // identity and would otherwise fail-closed).
                        using (LatticeAccessGateContext.EnterSystemOrigin())
                        using (LatticeAtomicBindingContext.With(state.State.BoundPhysicalTreeId))
                        {
                            // Bound to the physical tree the saga will commit on:
                            // a routing activation still addressing another copy
                            // refuses the batch rather than placing it there
                            // (issue #4358), and the catch below re-binds.
                            if (reportStamps)
                                reported = await SetManyReportingStampsAsync(preparedDispatch!, lattice, slice).ConfigureAwait(true);
                            else
                                await lattice.SetManyAsync(slice).ConfigureAwait(true);
                        }
                    }
                }
                catch (Exception ex)
                {
                    batchFailure = ex;
#if LATTICE_DIAG
                    DiagSink.Write($"[DIAG saga-execute-batch-fault] op={OperationKey} tree={state.State.TreeId} startIndex={startIndex} totalEntries={totalEntries} ex={batchFailure.GetType().Name} msg={batchFailure.Message.Replace(System.Environment.NewLine, " | ")}");
#endif
                }

                // Record per-key duration as elapsed / count - the
                // batched dispatch makes individual per-key timing
                // unrecoverable from the saga's vantage point, but the
                // average is the right shape for the per-key duration
                // histogram (matches how dashboards consume it).
                var batchElapsedMs = System.Diagnostics.Stopwatch.GetElapsedTime(batchStartTicks).TotalMilliseconds;
                if (remaining > 0)
                {
                    var perKeyAvgMs = batchElapsedMs / remaining;
                    for (var i = 0; i < remaining; i++)
                    {
                        LatticeMetrics.SagaPerKeyDuration.Record(perKeyAvgMs, sagaTreeTag, sagaWalPartitionsTag, sagaTenantTag);
                    }
                }

                // Issue #4522: the saga holds each key's original prepare stamp
                // while the buckets are still pending, and persists it with the
                // checkpoint below, so the committed-values backstop can carry
                // it. The prepares reported them (issue #6900), or they are read
                // back now. The read must account for every entry: one that faults
                // or misses a key fails the batch, which is retried (re-preparing
                // is idempotent) and, once the retries are spent, aborts, so the
                // saga never commits without each key's stamp.
                var prevOriginalStamps = state.State.OriginalPrepareStamps;
                var prevOriginalStampsTree = state.State.OriginalPrepareStampsPhysicalTreeId;
                if (batchFailure is null && !TryAdoptReportedStamps(reported))
                {
                    if (reportStamps)
                        RecordReadBackSlowPath(state.State.BoundPhysicalTreeId ?? state.State.TreeId, LatticeMetrics.PrepareStampReadBackUnreported);
                    try
                    {
                        await ReadBackOriginalPrepareStampsAsync(readBackClosure).ConfigureAwait(true);
                    }
                    catch (Exception ex)
                    {
                        state.State.OriginalPrepareStamps = prevOriginalStamps;
                        state.State.OriginalPrepareStampsPhysicalTreeId = prevOriginalStampsTree;
                        batchFailure = ex;
                    }
                }

                StagedEntries? before = null;
                if (batchFailure is null)
                {
                    try
                    {
                        before = await AdoptChangesForDeletesAsync().ConfigureAwait(true);
                    }
                    catch (Exception ex)
                    {
                        state.State.OriginalPrepareStamps = prevOriginalStamps;
                        state.State.OriginalPrepareStampsPhysicalTreeId = prevOriginalStampsTree;
                        batchFailure = ex;
                    }
                }

                if (batchFailure is null)
                {
                    // Whole batch committed - single post-batch
                    // checkpoint advancing NextIndex to Entries.Count.
                    // Class B snapshot/restore: identical contract to
                    // the D1 post-fan-out persist.
                    var prevNextIndex = state.State.NextIndex;
                    var prevRetriesOnCurrentStep = state.State.RetriesOnCurrentStep;
                    state.State.NextIndex = totalEntries;
                    state.State.RetriesOnCurrentStep = 0;
                    try
                    {
                        await WriteSagaStateAsync("execute-batch-commit");
                    }
                    catch
                    {
                        state.State.NextIndex = prevNextIndex;
                        state.State.RetriesOnCurrentStep = prevRetriesOnCurrentStep;
                        state.State.OriginalPrepareStamps = prevOriginalStamps;
                        state.State.OriginalPrepareStampsPhysicalTreeId = prevOriginalStampsTree;
                        before?.PutBack(state.State);
                        throw;
                    }
#if LATTICE_DIAG
                    DiagSink.Write($"[DIAG saga-execute-batch-exit] op={OperationKey} tree={state.State.TreeId} startIndex={startIndex} totalEntries={totalEntries} elapsedMs={swBatch.Elapsed.TotalMilliseconds:F0}");
#endif
                    break;
                }

                // Batch failed. The routing tier refused it because the logical
                // tree no longer resolves to the copy the saga is bound to
                // (issue #4358): re-bind to the copy it resolves to now and
                // re-dispatch there, without spending the retry budget - the
                // batch did not fail, it was addressed to a copy that moved.
                if (batchFailure is StaleTreeRoutingException moved
                    && bindingMoves < MaxBindingMovesPerDispatch
                    && SagaCopyBinding.RebindsAfterRefusal(state.State.BoundPhysicalTreeId, moved.StalePhysicalTreeId)
                    && await TryRebindToResolvedCopyAsync().ConfigureAwait(true))
                {
                    bindingMoves++;
                    continue;
                }

                // Identical retry / compensate-pivot
                // contract to D1's per-batch loop.
                //
                // Detect the terminal-shutdown refusal shape before
                // the retry decision. The writer-side drain on host
                // shutdown surfaces a LatticeShuttingDownException
                // (or the legacy InvalidOperationException whose
                // message names WalDrainBudget, or the Orleans
                // grain-rejection shape that fires when a leaf grain
                // has already been deactivated); all three shapes
                // are terminal for the remainder of the silo's
                // lifetime (the writer is shutting down). Retrying
                // against the same drained writer wastes the retry
                // budget and eventually races grain deactivation
                // into an OrleansMessageRejectionException cascade.
                // The shutdown fast-path below therefore skips the
                // retry and the compensate-pivot and throws
                // LatticeShuttingDownException without persisting
                // anything: the saga stays at Execute and resumes on
                // the next silo activation. No sentinel is stamped and
                // no outcome counter is emitted on this path.
                var isShutdownRefused = IsTerminalShutdownRefusal(batchFailure);

                // Saga-coordinator predicate: detect the saturation
                // refusal shape (either from the saga's own
                // QuiesceOnSaturatedAsync gate throwing
                // LatticeSaturatedException or from the writer-side
                // admission gate's LatticeSaturatedException bubbling
                // up through SetManyAsync). The caller-recovery
                // contract is different from the shutdown case:
                // saturation is recoverable (the caller can back off
                // and retry), so the saga preserves its persisted
                // state at Execute with the current NextIndex (so a
                // reminder-driven resume can re-try later) and throws
                // LatticeSaturatedException to the caller for
                // attribution. Running compensation here would
                // re-enter the same throttled storage account and
                // amplify the 409-Conflict burst exactly as the
                // pre-saga-saturation-fast-path retry loop did.
                var isSaturationRefused = !isShutdownRefused && IsTerminalSaturationRefusal(batchFailure);

                if (isShutdownRefused)
                {
                    // Hard shutdown fast-path: skip every subsequent
                    // grain RPC and state-store write the normal
                    // compensate-pivot path would issue. The host is
                    // going away; the Azure-Tables grain-storage
                    // backend is the same backend the WAL writer just
                    // refused us on, so a WriteSagaStateAsync call
                    // would also race the drain and either time out
                    // or wedge for the host's deactivation deadline.
                    // Worse, the compensate-pivot path also runs
                    // RecordTerminalDecisionAsync (an ITxRegistryGrain
                    // RPC), UnregisterKeepaliveAsync (a reminder
                    // service RPC), and SlideTtlAsync (another
                    // reminder RPC) - every one of which routes
                    // through the same grain-dispatch chain that is
                    // already piling up parked activations under the
                    // shutdown lifecycle. Throw directly: the
                    // persisted state stays at Execute with the
                    // current NextIndex, the keepalive reminder
                    // remains registered, and the next silo
                    // activation re-runs the saga from where it left
                    // off (the leaf-side pending-tx buckets are also
                    // preserved by the same crash-resume path). The
                    // emitted outcome counter increment is sacrificed
                    // on this path - operators see the
                    // LatticeShuttingDownException at the caller's
                    // catch site, which is the same operational
                    // signal.
                    //
                    // Logged at Information rather than Warning: this
                    // is the saga doing the right thing under host
                    // shutdown (clean fast-fail, no retry burndown,
                    // resumable from persisted state). Warning-level
                    // logs trip the cohort runner's "exception line"
                    // verdict classifier; the fast-path is a
                    // normal-operation event and should not trip it.
                    // The inner cause is omitted from the log call
                    // because it is preserved on the thrown
                    // LatticeShuttingDownException.InnerException and
                    // any catch site that wants the full stack will
                    // see it there.
                    Logger.LogInformation(
                        "Atomic-write saga {OperationKey}: shutdown-refused fast-path. Bypassing compensate / state-persist / reminder-unregister to keep the host's deactivation deadline. Saga will resume from NextIndex={Index} on the next silo activation. Cause: {CauseType}: {CauseMessage}",
                        OperationKey, state.State.NextIndex, batchFailure.GetType().Name, batchFailure.Message);
                    throw new LatticeShuttingDownException(
                        $"Atomic write saga for tree '{state.State.TreeId}' could not complete because the silo is shutting down; the saga will resume on the next silo activation.",
                        batchFailure);
                }

                if (isSaturationRefused)
                {
                    // Saga saturation fast-path. Same shape as the
                    // shutdown fast-path above: skip the retry,
                    // skip the compensate-pivot (which would re-enter
                    // the same throttled storage account and amplify
                    // the 409-Conflict burst), preserve the saga's
                    // persisted state at Execute with the current
                    // NextIndex, and throw LatticeSaturatedException
                    // to the caller for attribution. The caller's
                    // recovery contract is to back off and re-issue
                    // the saga (same operationId) once the per-tree
                    // saturation signal returns to Healthy - the
                    // saga's idempotent-replay path on the same
                    // operationId observes the persisted state and
                    // resumes from NextIndex without re-running
                    // already-committed entries.
                    //
                    // Logged at Information (same rationale as the
                    // shutdown fast-path): the saga is doing the
                    // right thing under saturation, this is a
                    // normal-operation event, and Warning-level logs
                    // trip the cohort runner's exception-line
                    // verdict classifier.
                    Logger.LogInformation(
                        "Atomic-write saga {OperationKey}: saturation-refused fast-path. Bypassing retry / compensate to avoid amplifying storage-side back-pressure. Saga will resume from NextIndex={Index} on the caller's next retry once the per-tree saturation signal returns to Healthy. Cause: {CauseType}: {CauseMessage}",
                        OperationKey, state.State.NextIndex, batchFailure.GetType().Name, batchFailure.Message);
                    // If the inner is already a LatticeSaturatedException,
                    // preserve its tree id for caller attribution;
                    // otherwise fall back to the saga's own tree id.
                    var attributedTreeId = ExtractSaturationTreeId(batchFailure) ?? state.State.TreeId;
                    LatticeMetrics.RecordSaturationRefusal(attributedTreeId, LatticeSaturationSource.AtomicWriteSaga);
                    throw new LatticeSaturatedException(
                        IsStorageFaultRefusal(batchFailure)
                            ? $"Atomic write saga for tree '{state.State.TreeId}' could not complete because a transient storage fault failed a WAL append; the outcome of that append is unknown. The saga resumes from NextIndex={state.State.NextIndex} when the caller retries with the same operation id."
                            : HasSaturationSource(batchFailure, LatticeSaturationSource.WalShardRefusal)
                                ? $"Atomic write saga for tree '{state.State.TreeId}' could not complete because a WAL shard refused an append before handing it to storage, so that append was not written. The saga resumes from NextIndex={state.State.NextIndex} when the caller retries with the same operation id."
                                : $"Atomic write saga for tree '{state.State.TreeId}' could not complete because the per-tree saturation signal stayed Saturated past the saga quiesce budget; the saga will resume on the caller's next retry once the signal returns to Healthy.",
                        treeId: attributedTreeId,
                        source: LatticeSaturationSource.AtomicWriteSaga,
                        innerException: batchFailure);
                }

                if (state.State.RetriesOnCurrentStep < MaxRetriesPerStep)
                {
#if LATTICE_DIAG
                    DiagSink.Write($"[DIAG saga-execute-batch-retry] op={OperationKey} tree={state.State.TreeId} startIndex={startIndex} retries={state.State.RetriesOnCurrentStep} ex={batchFailure.GetType().Name} msg={batchFailure.Message.Replace(System.Environment.NewLine, " | ")}");
#endif
                    var prevRetriesOnCurrentStep = state.State.RetriesOnCurrentStep;
                    state.State.RetriesOnCurrentStep++;
                    try
                    {
                        await WriteSagaStateAsync("execute-batch-retry");
                    }
                    catch
                    {
                        state.State.RetriesOnCurrentStep = prevRetriesOnCurrentStep;
                        throw;
                    }
                    Logger.LogWarning(batchFailure,
                        "Atomic-write saga {OperationKey}: retrying batch from index {Index} (attempt {Attempt}).",
                        OperationKey, state.State.NextIndex, state.State.RetriesOnCurrentStep);
                    continue;
                }

                // Exhausted retries - pivot to compensation. Class B
                // snapshot/restore: identical contract to the
                // historical compensate-pivot site.
                var prevPhase = state.State.Phase;
                var prevFailureMessage = state.State.FailureMessage;
                var prevRetriesOnCurrentStepPivot = state.State.RetriesOnCurrentStep;
                state.State.Phase = AtomicWritePhase.Compensate;
                state.State.FailureMessage = batchFailure.Message;
                state.State.RetriesOnCurrentStep = 0;
                try
                {
                    await WriteSagaStateAsync("execute-to-compensate");
                }
                catch
                {
                    state.State.Phase = prevPhase;
                    state.State.FailureMessage = prevFailureMessage;
                    state.State.RetriesOnCurrentStep = prevRetriesOnCurrentStepPivot;
                    throw;
                }
                return;
            }

            if (quiesceRoutingChanges > MaxQuiesceRoutingChanges)
            {
                throw new InvalidOperationException(
                    $"Atomic-write saga {OperationKey} could not dispatch because the shard-map routing epoch kept changing.");
            }
        }

#if LATTICE_DIAG
        DiagSink.Write($"[DIAG saga-execute-phase-exit] op={OperationKey} tree={state.State.TreeId} nextIndex={state.State.NextIndex} totalEntries={state.State.Entries.Count} elapsedMs={swPhase.Elapsed.TotalMilliseconds:F0}");
#endif
    }

    /// <summary>
    /// Marks the saga Completed, unregisters the keepalive reminder, arms the
    /// retention reminder (via the shared TtlGrain base) for delayed state
    /// cleanup, and requests deactivation. Safe to call in both success and
    /// post-compensation paths. <paramref name="success"/> gates emission of
    /// the terminal <see cref="LatticeTreeEventKind.AtomicWriteCompleted"/>
    /// event - rolled-back sagas do not publish a completion event because
    /// no write actually committed.
    /// </summary>
    private async Task CompleteSagaAsync(bool success)
    {
        // Capture the batch size before the staged payload is released below.
        // The AtomicWriteBatchSize histogram (recorded after the terminal
        // persist) reports this saga's entry count, which is no longer
        // readable from state.State.Entries once ReleaseStagedPayload has
        // emptied it.
        var completedBatchSize = state.State.Entries.Count;

        // Class B snapshot/restore at Site 8 (CompleteSagaAsync terminal
        // persist). A failure here would leave Phase=Completed in memory
        // while disk still says Execute. The ExecuteAsync L159
        // Phase==Completed short-circuit then reports false success on
        // every retry from the same activation, but a reactivation finds
        // disk at Execute and re-runs the entire saga.
        //
        // The terminal checkpoint also releases the heavy staged batch (see
        // ReleaseStagedPayload) so a Completed saga's persisted footprint
        // stays lightweight for the whole retention window. Snapshot those
        // byte[]-bearing fields alongside Phase: a failed "complete" persist
        // must restore the full pre-terminal state so the same activation can
        // retry (and a reactivation re-reads the intact Execute/Compensate
        // state from disk), exactly as the Phase rollback already guarantees.
        var prevPhase = state.State.Phase;
        var prevRetriesOnCurrentStep = state.State.RetriesOnCurrentStep;
        var prevEntries = state.State.Entries;
        var prevPreValues = state.State.PreValues;
        var prevEntryDeltas = state.State.EntryDeltas;
        var prevEntryDeletes = state.State.EntryDeletes;
        var prevChangeKinds = state.State.ChangeKinds;
        var prevDelta = state.State.Delta;
        state.State.Phase = AtomicWritePhase.Completed;
        state.State.RetriesOnCurrentStep = 0;
        ReleaseStagedPayload();
        var completedTxid = state.State.TransactionId;
        Exception? terminalFault = null;
        try
        {
            await WriteSagaStateAsync("complete");
        }
        catch (Exception ex)
        {
            terminalFault = ex;
        }

        // A terminal write that lost an ETag check may still have landed (issue
        // #3572). Re-read the row: when the Completed checkpoint is durable, the
        // rest of this method's cleanup - keepalive, retention, metrics, the
        // completion event, the registry forget - runs exactly once, here,
        // rather than being skipped by the throw and never redone.
        if (terminalFault is not null
            && !(GrainStateWriteFaults.IsTranslatedConflict(terminalFault)
                && await ConfirmLandedTerminalAsync(
                    s => s.Phase == AtomicWritePhase.Completed && s.TransactionId == completedTxid,
                    "complete")))
        {
            state.State.Phase = prevPhase;
            state.State.RetriesOnCurrentStep = prevRetriesOnCurrentStep;
            state.State.Entries = prevEntries;
            state.State.PreValues = prevPreValues;
            state.State.EntryDeltas = prevEntryDeltas;
            state.State.EntryDeletes = prevEntryDeletes;
            state.State.ChangeKinds = prevChangeKinds;
            state.State.Delta = prevDelta;
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(terminalFault);
        }

        await UnregisterKeepaliveAsync();
        await SlideTtlAsync();
        _terminalRetentionEnsured = true;

        // Emit a terminal outcome counter for operators. "committed" = all
        // writes applied; "failed" = the saga aborted (recorded the abort
        // decision and broadcast the abort terminals) after a Prepare/Execute
        // failure surrogate was recorded; "compensated" = aborted for a
        // reason that was not captured as a surrogate failure (e.g. explicit
        // caller cancellation path); "shutdown_refused" = the persisted
        // FailureMessage carries ShutdownRefusedFailurePrefix. No current
        // path stamps that prefix - the shutdown fast-path in
        // ExecutePhaseAsync throws without settling the saga - so the arm is
        // retained for compatibility rather than produced by current code.
        // Lets operators distinguish saga failures caused by shutdown
        // coincidence from saga failures caused by genuine commit conflicts
        // on the same operator dashboard.
        var failureMessage = state.State.FailureMessage;
        var outcome = success
            ? "committed"
            : (failureMessage is not null
                ? (failureMessage.StartsWith(ShutdownRefusedFailurePrefix, StringComparison.Ordinal)
                    ? "shutdown_refused"
                    : "failed")
                : "compensated");
        LatticeMetrics.AtomicWriteCompleted.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, _metricTreeId ?? state.State.TreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagOutcome, outcome),
            LatticeTenantLabel.ForTree(state.State.TreeId));

        // End-to-end saga duration and batch size, paired histograms tagged
        // by the same {tree, outcome} dimensions as AtomicWriteCompleted so
        // operators can pivot from "how many sagas committed?" to "how long
        // did they take?" and "how big were they?" on the same dashboard.
        // SagaStartedAtTicks is captured once on the first PrepareAsync and
        // persisted across reminder-driven recovery, so the recorded ms
        // reflects true wall-clock cost (including any time the saga was
        // suspended across silo restarts). A legacy persisted state with a
        // missing Id-17 slot decodes SagaStartedAtTicks to 0; the duration
        // record is suppressed in that case rather than emit a misleadingly
        // huge "ticks since 0001-01-01" value.
        if (state.State.SagaStartedAtTicks > 0)
        {
            var elapsedMs = (DateTimeOffset.UtcNow.UtcTicks - state.State.SagaStartedAtTicks)
                / (double)TimeSpan.TicksPerMillisecond;
            LatticeMetrics.AtomicWriteDuration.Record(elapsedMs,
                new KeyValuePair<string, object?>(LatticeMetrics.TagTree, _metricTreeId ?? state.State.TreeId),
                new KeyValuePair<string, object?>(LatticeMetrics.TagOutcome, outcome),
                LatticeTenantLabel.ForTree(state.State.TreeId));
        }

        LatticeMetrics.AtomicWriteBatchSize.Record(completedBatchSize,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, _metricTreeId ?? state.State.TreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagOutcome, outcome),
            LatticeTenantLabel.ForTree(state.State.TreeId));

        // Publish AtomicWriteCompleted only when the saga committed all writes.
        // Aborted sagas publish a transaction-registry abort and TxAbort terminal;
        // prepared per-key writes are discarded rather than rolled back by per-key
        // tombstone/restore writes, so there is no committed write to notify
        // subscribers about.
        if (success)
        {
            await PublishCompletedEventAsync();
        }

        // Strict per-tree atomic-visibility cleanup: every touched leaf
        // has now applied its terminal (and therefore drained its
        // pending-tx bucket for this saga), so no leaf will ever
        // consult the registry for this txid again. Forget the
        // decision so the registry's persisted footprint stays
        // bounded by in-flight + recently-completed sagas. Best-effort:
        // a transient failure here leaves a tombstone behind that the
        // next saga on the same tree will eventually amortise; it is
        // not worth a retry loop on the saga critical path.
        try
        {
            var txid = state.State.TransactionId;
            if (txid != Guid.Empty)
            {
                var registry = RegistryFor(state.State.TreeId, txid);
                await registry.ForgetAsync(txid);
            }
        }
        catch
        {
            // Swallow - registry GC is non-critical.
        }

        this.DeactivateOnIdle();
    }

    /// <summary>
    /// Releases the heavy staged-batch payload from the persisted saga state as
    /// part of the terminal (<see cref="AtomicWritePhase.Completed"/>)
    /// checkpoint. A completed saga is retained only so that an idempotent
    /// re-entry - or a reminder-driven reactivation - can re-derive its
    /// lightweight <c>outcome</c>: <see cref="AtomicWriteState.Phase"/>,
    /// <see cref="AtomicWriteState.FailureMessage"/>,
    /// <see cref="AtomicWriteState.KeyFingerprint"/> and
    /// <see cref="AtomicWriteState.TransactionId"/>. None of those need the
    /// byte[]-bearing staged batch, and every consumer that does
    /// (the batched execute dispatch, the guard evaluation over the pre-saga
    /// snapshots, the per-leaf terminal broadcast, the batch-size metric) has
    /// already run by the time this checkpoint is reached.
    /// <para>
    /// Left in place, the batch - the new values in
    /// <see cref="AtomicWriteState.Entries"/>, the pre-saga snapshots in
    /// <see cref="AtomicWriteState.PreValues"/>, and the optional per-entry
    /// delta/delete channels - would pin the saga's full value payload in the
    /// grain store for the entire
    /// <see cref="LatticeOptions.AtomicWriteRetention"/> window (default 48h),
    /// until the retention reminder clears the record. Across a
    /// high-cardinality bulk re-projection (one saga per touched key) that
    /// retained payload dominates the persisted footprint. Clearing it here
    /// bounds a completed saga to its outcome fields.
    /// </para>
    /// <para>
    /// The small scalar/metadata fields (<see cref="AtomicWriteState.TouchedShards"/>,
    /// <see cref="AtomicWriteState.Guard"/>, <see cref="AtomicWriteState.VectorClock"/>,
    /// <see cref="AtomicWriteState.CrossTreeParticipants"/>) are intentionally
    /// retained: they carry no value bytes, so they contribute nothing to the
    /// footprint. Fresh empty collections are assigned (rather than the shared
    /// instances cleared in place) so the caller can snapshot the prior
    /// references and restore them verbatim if the terminal persist fails.
    /// </para>
    /// </summary>
    private void ReleaseStagedPayload()
    {
        state.State.Entries = [];
        state.State.PreValues = [];
        state.State.EntryDeltas = null;
        state.State.EntryDeletes = null;
        state.State.ChangeKinds = null;
        state.State.Delta = null;
    }

    /// <summary>
    /// Extracts <c>operationId</c> from the composite grain key
    /// (<c>{treeId}/{operationId}</c>, split at
    /// <see cref="OperationKeySeparator"/>) and stamps it into Orleans
    /// <see cref="RequestContext"/> so downstream <c>SetAsync</c> /
    /// <c>DeleteAsync</c> calls made by this saga carry the correlation id
    /// onto their emitted <see cref="LatticeTreeEvent"/>s.
    /// </summary>
    private void StampOperationIdContext()
    {
        var idx = OperationKeySeparator(OperationKey);
        if (idx < 0 || idx == OperationKey.Length - 1) return;
        var opId = OperationKey[(idx + 1)..];
        RequestContext.Set(LatticeEventConstants.OperationIdRequestContextKey, opId);
    }

    /// <summary>
    /// Stamps the saga's persisted transaction id onto Orleans
    /// <see cref="RequestContext"/> so every write the saga issues (the
    /// batched execute-phase dispatch) surfaces with the same
    /// <see cref="LatticeMutation.TransactionId"/>. Lazily mints an id
    /// when persisted state is empty (e.g. legacy persisted state or a
    /// reactivation after a crash that pre-dated this field) so resumed
    /// sagas always share a non-empty id across their remaining emits.
    /// </summary>
    private void StampTransactionIdContext()
    {
        if (state.State.TransactionId == Guid.Empty)
        {
            state.State.TransactionId = TxRegistryRouting.MintTransactionId(TxRegistryRouting.ResolveShardCount(optionsMonitor));
        }
        LatticeTransactionContext.Set(state.State.TransactionId);
    }

    /// <summary>
    /// Re-establishes the saga's persisted author-delta carry on Orleans
    /// <see cref="RequestContext"/> so every write the saga issues (the
    /// batched execute-phase dispatch) surfaces with the same
    /// <see cref="LatticeMutation.Delta"/> as the original batch.
    /// No-op when the caller did not supply a delta context on the first
    /// <see cref="ExecuteAsync"/> call.
    /// </summary>
    private void StampDeltaContext()
    {
        if (state.State.Delta is null) return;
        LatticeDeltaContext.Current = state.State.Delta;
    }

    /// <summary>
    /// Re-establishes the saga's persisted vector-clock frontier on
    /// Orleans <see cref="RequestContext"/> so every write in the saga's
    /// batched <see cref="AtomicWritePhase.Execute"/>-phase dispatch emits a
    /// <see cref="LatticeMutation"/> carrying the identical
    /// <see cref="LatticeMutation.VectorClock"/> across the batch.
    /// Setting <see langword="null"/> explicitly clears any stale
    /// ambient context inherited from the reminder-driven activation
    /// so a saga that captured a null frontier emits null verbatim.
    /// </summary>
    private void StampVectorClockContext()
    {
        LatticeVectorClockContext.Current = state.State.VectorClock;
    }

    /// <summary>
    /// Re-establishes the saga's persisted batch size on Orleans
    /// <see cref="RequestContext"/> via
    /// <see cref="LatticeAtomicBatchContext"/> as a saga-wide
    /// <c>(Size, Index=0)</c> default at the head of every
    /// <see cref="RunSagaAsync"/> entry. The execute phase overrides it
    /// inside its own <see cref="Orleans.Lattice.LatticeAtomicBatchContext.With(System.Nullable{System.ValueTuple{int, int}})"/> scope
    /// around each batched dispatch (adding the key-to-global-index map);
    /// the saga-wide stamp is what reminder-driven re-entry observes
    /// before that dispatch runs and what an uncaught throw out of the
    /// scope leaves visible to any post-saga publish
    /// helper. Persisted-zero (legacy state from before this field
    /// existed, or a saga that never entered Prepare) clears the
    /// ambient explicitly so a single-key non-saga write running on
    /// the same activation observes the absent default.
    /// </summary>
    private void StampAtomicBatchContext()
    {
        LatticeAtomicBatchContext.Current = state.State.AtomicBatchSize > 0
            ? (state.State.AtomicBatchSize, 0)
            : null;
    }

    private async Task PublishCompletedEventAsync()
    {
        var treeId = state.State.TreeId;
        if (string.IsNullOrEmpty(treeId)) return;
        var options = optionsMonitor.Get(treeId);
        if (!await _eventsGate.IsEnabledAsync(grainFactory, treeId, options)) return;
        var idx = OperationKeySeparator(OperationKey);
        var opId = idx < 0 || idx == OperationKey.Length - 1 ? null : OperationKey[(idx + 1)..];
        var evt = new LatticeTreeEvent
        {
            Kind = LatticeTreeEventKind.AtomicWriteCompleted,
            TreeId = treeId,
            Key = null,
            ShardIndex = null,
            OperationId = opId,
            AtUtc = DateTimeOffset.UtcNow,
        };
        await LatticeEventPublisher.PublishAsync(GrainContext.ActivationServices, options, evt, Logger);
    }

    private readonly PublishEventsGate _eventsGate = new();

    /// <summary>
    /// Cached per-activation metric tags. The five histograms
    /// (<see cref="LatticeMetrics.SagaFanoutSize"/>,
    /// <see cref="LatticeMetrics.SagaPerKeyDuration"/>,
    /// <see cref="LatticeMetrics.SagaPrepareDuration"/>,
    /// <see cref="LatticeMetrics.SagaTerminalDecisionDuration"/>,
    /// <see cref="LatticeMetrics.SagaBroadcastDuration"/>) all share
    /// the same <c>(tree, walPartitions, tenant)</c> tags. The tags are
    /// constructed once per activation (per-saga lifetime, since
    /// AtomicWriteGrain uses per-operation grain keys) and reused
    /// across every <c>Record</c> call. This avoids allocating fresh
    /// <see cref="KeyValuePair{TKey, TValue}"/> boxes (the
    /// int <c>walPartitions</c> is boxed into <c>object?</c>) per
    /// histogram observation. The cache also closes the
    /// pre-instrumentation duplication where both
    /// <see cref="RunSagaAsync"/> and <see cref="ExecutePhaseAsync"/>
    /// independently rebuilt the same tags per saga.
    /// </summary>
    private (KeyValuePair<string, object?> Tree, KeyValuePair<string, object?> WalPartitions, KeyValuePair<string, object?> Tenant)? _sagaMetricTags;

    /// <summary>
    /// Returns the cached per-saga metric tag pair, building it on
    /// first access. See <see cref="_sagaMetricTags"/> for the
    /// allocation-reduction rationale.
    /// </summary>
    private (KeyValuePair<string, object?> Tree, KeyValuePair<string, object?> WalPartitions, KeyValuePair<string, object?> Tenant) GetSagaMetricTags()
    {
        if (_sagaMetricTags is { } cached)
        {
            return cached;
        }
        // Source the tree id from the grain key rather than
        // state.State.TreeId so the cache is correctly populated even
        // when the first observation fires before PrepareAsync has
        // initialised the persisted state (e.g. RegisterKeepaliveAsync
        // runs at saga entry, before PrepareAsync sets
        // state.State.TreeId; reading from state at that point would
        // cache a null tree tag for the activation's lifetime).
        // The grain key is "{treeId}/{operationId}", so the prefix before the
        // last separator is the tree id - see OperationKeySeparator for why the
        // last one and not the first (a tenant-composed tree id is itself
        // segmented, so a first-slash split would report tree="t").
        var grainKey = GrainContext.GrainId.Key.ToString()!;
        var slashIndex = OperationKeySeparator(grainKey);
        var treeIdFromKey = slashIndex >= 0 ? grainKey[..slashIndex] : grainKey;
        var built = (
            Tree: new KeyValuePair<string, object?>(LatticeMetrics.TagTree, _metricTreeId ?? treeIdFromKey),
            WalPartitions: new KeyValuePair<string, object?>(
                LatticeMetrics.TagWalPartitions,
                // Metric-only: reads from the live IOptionsMonitor
                // rather than the LatticeOptionsResolver tree-registry
                // pin, because the cached tag is a hot-path field on
                // a synchronous getter and threading the async
                // resolver through every caller would not buy
                // correctness here - this value is a histogram
                // attribution tag, not the routing-truth value used
                // by WalCommitLogWriter / BPlusLeafGrain (those go
                // through the resolver). The tag drifts from the
                // routing-truth value only when the operator retunes
                // LatticeOptions.WalPartitions on a live silo whose
                // trees were registered at a different value - the
                // resolver continues to route against the pin, so
                // routing stays correct; only the metric attribution
                // can lag. Documented gap; promote to the resolver
                // if the lag ever surfaces as an operator-visible
                // observability bug.
                optionsMonitor.Get(treeIdFromKey).WalPartitions),
            Tenant: LatticeTenantLabel.ForTree(treeIdFromKey));
        _sagaMetricTags = built;
        return built;
    }

    /// <summary>
    /// Wraps a single <c>state.WriteStateAsync()</c> call with timing
    /// instrumentation: records the wall-clock duration on
    /// <see cref="LatticeMetrics.SagaCheckpointDuration"/> tagged with
    /// the saga's tree, wal-partitions, and the supplied
    /// <paramref name="phase"/> tag identifying the call site.
    /// <para>
    /// Used in place of <c>await state.WriteStateAsync()</c> at every
    /// persist site on this grain so the per-saga checkpoint cost can
    /// be decomposed across the ~10 distinct sites without joining
    /// instruments at dashboard time. The <c>try/finally</c> ensures
    /// the histogram captures even on the failure path; the caller's
    /// surrounding rollback <c>try/catch</c> still observes the
    /// original exception unchanged.
    /// </para>
    /// <para>
    /// Per-call allocation: zero heap allocations beyond the
    /// <see cref="KeyValuePair{TKey, TValue}"/> struct passed to
    /// <c>Record</c> (stack-allocated; the <see cref="string"/>
    /// <paramref name="phase"/> value avoids the int-boxing that the
    /// wal-partitions tag pays once-per-activation in
    /// <see cref="GetSagaMetricTags"/>).
    /// </para>
    /// </summary>
    /// <param name="phase">
    /// Short string tag identifying the call site (e.g. <c>"prepare"</c>,
    /// <c>"execute-batch-commit"</c>, <c>"complete"</c>). Should be a
    /// string literal so it is interned and observation-time
    /// allocation is bounded to the struct itself.
    /// </param>
    private async Task WriteSagaStateAsync(string phase)
    {
        ThrowIfStateConflicted();
        var (treeTag, walTag, tenantTag) = GetSagaMetricTags();
        var startTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            await state.WriteStateAsync();
        }
        catch (Exception ex)
        {
            var translated = OnStateWriteFault(ex, phase);
            if (translated is null)
            {
                throw;
            }

            throw translated;
        }
        finally
        {
            LatticeMetrics.SagaCheckpointDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds,
                new System.Diagnostics.TagList
                {
                    treeTag,
                    walTag,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagPhase, phase),
                    tenantTag,
                });
        }
    }

    /// <summary>
    /// Classifies a failed saga state write (issue #3572). An
    /// optimistic-concurrency conflict means the write may have landed while
    /// this activation's cached ETag went stale, so every later write would
    /// fail the same way: the activation marks itself conflicted, requests
    /// deactivation, and the caller's retry lands on a fresh activation that
    /// reloads the row and resumes from what is durable. Every persisted step
    /// is idempotent on resume (the same path crash recovery takes), and the
    /// commit or abort decision lives in the write-once registry, so the retry
    /// neither double-applies nor loses a decision. A provider exception type
    /// is translated so it never crosses the grain boundary; a BCL fault
    /// propagates unchanged. Returns <see langword="null"/> to rethrow the
    /// original.
    /// </summary>
    private LatticeStateWriteFailedException? OnStateWriteFault(Exception failure, string phase)
    {
        var translated = GrainStateWriteFaults.Translate(StateWriteGrainType, OperationKey, failure);
        if (translated is { Conflict: true })
        {
            _stateConflicted = true;
            Logger.LogWarning(
                failure,
                "Atomic-write saga {OperationKey}: the {Phase} state write lost an optimistic-concurrency check (the write may have landed); deactivating so the next call reloads durable state.",
                OperationKey,
                phase);
            this.DeactivateOnIdle();
        }

        return translated;
    }

    /// <summary>
    /// Confirms that a terminal state write which reported an ETag conflict had
    /// in fact landed (issue #3572). The re-read refreshes the cached ETag and
    /// loads the durable row, so on success the activation is trustworthy again
    /// and the conflicted flag is cleared; the deactivation already requested
    /// still runs once the terminal cleanup finishes. Returns
    /// <see langword="false"/> when the write did not land or the re-read
    /// failed, leaving the activation conflicted.
    /// </summary>
    private async Task<bool> ConfirmLandedTerminalAsync(Func<AtomicWriteState, bool> landed, string phase)
    {
        if (!await GrainStateWriteFaults.TryConfirmLandedAsync(state, landed))
        {
            return false;
        }

        _stateConflicted = false;
        Logger.LogInformation(
            "Atomic-write saga {OperationKey}: the conflicted {Phase} state write had landed; completing terminal cleanup.",
            OperationKey,
            phase);
        return true;
    }

    /// <summary>
    /// Runs the terminal cleanup idempotently for a saga whose durable phase is
    /// already terminal: unregisters the keepalive, arms (or slides) the
    /// retention reminder, and, for a Completed saga, forgets its registry
    /// decision. The activation that wrote the terminal checkpoint normally does
    /// all of this, but a terminal write that landed and then reported a
    /// conflict (issue #3572), or a crash straight after the checkpoint, skips
    /// it; a fresh activation that finds the terminal phase redoes it here, so
    /// the row is always eventually cleared. Every step is idempotent. Runs at
    /// most once per activation. The completion metrics and the
    /// <see cref="LatticeTreeEventKind.AtomicWriteCompleted"/> event are not
    /// re-emitted: this activation cannot tell whether a predecessor already
    /// emitted them, and a duplicate is worse than the rare loss.
    /// </summary>
    private async Task EnsureTerminalRetentionAsync()
    {
        if (_terminalRetentionEnsured)
        {
            return;
        }

        await UnregisterKeepaliveAsync();
        await SlideTtlAsync();
        _terminalRetentionEnsured = true;

        var txid = state.State.TransactionId;
        if (state.State.Phase == AtomicWritePhase.Completed && txid != Guid.Empty)
        {
            try
            {
                await RegistryFor(state.State.TreeId, txid).ForgetAsync(txid);
            }
            catch (Exception ex)
            {
                // Registry GC is non-critical, exactly as on the first pass.
                Logger.LogDebug(ex,
                    "Atomic-write saga {OperationKey}: re-entry registry forget failed; ignoring.",
                    OperationKey);
            }
        }
    }

    /// <summary>
    /// Fails fast once an earlier state write conflicted, so a call that reaches
    /// this activation before it deactivates neither drives the saga from
    /// untrusted in-memory state nor retries a write that cannot succeed.
    /// </summary>
    private void ThrowIfStateConflicted()
    {
        if (_stateConflicted)
        {
            throw GrainStateWriteFaults.ConflictedActivation(StateWriteGrainType, OperationKey);
        }
    }


    /// <summary>
    /// Re-throws a remembered failure when the caller re-invokes a terminal
    /// but failed saga. The grain normally deactivates on completion so this
    /// is mainly a defensive path for short-lived re-entry. Mirrors the
    /// throw shape in <see cref="RunSagaAsync"/> for the same-cause regime:
    /// <see cref="LatticeShuttingDownException"/> when the persisted
    /// FailureMessage carries the shutdown-refused sentinel, plain
    /// <see cref="InvalidOperationException"/> otherwise.
    /// </summary>
    private Task TryThrowFailureAsync()
    {
        var failureMessage = state.State.FailureMessage;
        if (failureMessage is not null)
        {
            var summary =
                $"Atomic write saga for tree '{state.State.TreeId}' previously{RolledBackVerdict}" +
                failureMessage;
            if (failureMessage.StartsWith(ShutdownRefusedFailurePrefix, StringComparison.Ordinal))
            {
                throw new LatticeShuttingDownException(summary);
            }
            throw new InvalidOperationException(summary);
        }
        return Task.CompletedTask;
    }

    private async Task RegisterKeepaliveAsync()
    {
        var (treeTag, walTag, tenantTag) = GetSagaMetricTags();
        var startTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            // The keepalive reminder is the saga's crash-recovery anchor, so its
            // registration is essential - unlike the best-effort first-write
            // bootstraps on LatticeGrain that defer on the same transient. Orleans'
            // reminder service initialises asynchronously after the silo reaches
            // Active, so a saga that starts inside that startup window (or just
            // after a partition/restart, as the cross-cluster chaos suite drives)
            // can see a transient "Reminder Service is still initializing"
            // OrleansException. Wait it out with a bounded retry rather than
            // failing the user's atomic write; a genuinely stuck service still
            // surfaces once the retry budget is exhausted.
            IGrainReminder? registered = null;
            await ReminderServiceReadiness.RetryWhileInitializingAsync(async () =>
                registered = await ReminderRegistry.RegisterOrUpdateReminder(
                    callingGrainId: GrainContext.GrainId,
                    reminderName: KeepaliveReminderName,
                    dueTime: TimeSpan.FromMinutes(1),
                    period: TimeSpan.FromMinutes(1)));
            _keepaliveReminder = registered;
        }
        finally
        {
            LatticeMetrics.SagaReminderDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds,
                new System.Diagnostics.TagList
                {
                    treeTag,
                    walTag,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagPhase, "register"),
                    tenantTag,
                });
        }
    }

    private async Task UnregisterKeepaliveAsync()
    {
        var (treeTag, walTag, tenantTag) = GetSagaMetricTags();
        try
        {
            // #6896: the handle this activation registered already carries the
            // reminder row's ETag, so dropping it needs no lookup first - the
            // lookup was one of the saga's three reminder-table round trips.
            // Cleared before the drop so a second completion path in this
            // activation looks the row up (and finds it gone) instead of
            // re-dropping. A resumed activation holds no handle, and a drop the
            // table refuses (the row changed since) is retried through a lookup.
            var held = _keepaliveReminder;
            _keepaliveReminder = null;
            if (held is not null)
            {
                try
                {
                    await DropKeepaliveAsync(held, treeTag, walTag, tenantTag);
                    return;
                }
                catch (Exception ex)
                {
                    Logger.LogDebug(ex,
                        "Atomic-write saga {OperationKey}: the registered keepalive handle was refused; looking the reminder up.",
                        OperationKey);
                }
            }

            var getStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            IGrainReminder? reminder;
            try
            {
                reminder = await ReminderRegistry.GetReminder(GrainContext.GrainId, KeepaliveReminderName);
            }
            finally
            {
                LatticeMetrics.SagaReminderDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(getStartTicks).TotalMilliseconds,
                    new System.Diagnostics.TagList
                    {
                        treeTag,
                        walTag,
                        new KeyValuePair<string, object?>(LatticeMetrics.TagPhase, "unregister-get"),
                        tenantTag,
                    });
            }

            if (reminder is not null)
            {
                await DropKeepaliveAsync(reminder, treeTag, walTag, tenantTag);
            }
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Atomic-write saga {OperationKey}: failed to unregister keepalive reminder.",
                OperationKey);
        }
    }

    private async Task DropKeepaliveAsync(
        IGrainReminder reminder,
        KeyValuePair<string, object?> treeTag,
        KeyValuePair<string, object?> walTag,
        KeyValuePair<string, object?> tenantTag)
    {
        var dropStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            await ReminderRegistry.UnregisterReminder(GrainContext.GrainId, reminder);
        }
        finally
        {
            LatticeMetrics.SagaReminderDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(dropStartTicks).TotalMilliseconds,
                new System.Diagnostics.TagList
                {
                    treeTag,
                    walTag,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagPhase, "unregister-drop"),
                    tenantTag,
                });
        }
    }
}
