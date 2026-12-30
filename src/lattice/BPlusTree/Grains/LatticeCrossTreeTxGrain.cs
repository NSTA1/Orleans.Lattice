using System.Buffers.Binary;
using System.Security.Cryptography;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Runtime;
using Orleans.Timers;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Coordinator for a cross-tree atomic write. See
/// <see cref="ILatticeCrossTreeTxGrain"/> for the contract. One activation per
/// <c>operationId</c> (this grain's key). Drives a two-level saga over the
/// participating trees' <see cref="IAtomicWriteGrain"/> sub-sagas:
/// <list type="number">
///   <item><description><b>Prepare.</b> Dispatch
///   <see cref="IAtomicWriteGrain.PrepareForCoordinatorAsync"/> to every tree's
///   sub-saga (keyed <c>{treeId}/{operationId}</c>). Each stages its writes into
///   hidden pending buckets, registers its per-tree registry to delegate the
///   sub-saga txid back to this coordinator, and parks.</description></item>
///   <item><description><b>Decide.</b> When every participant votes
///   <see cref="CrossTreePrepareVote.Prepared"/>, persist
///   <see cref="CrossTreeTxPhase.Committed"/> - the single global decision
///   moment that flips the batch visible on every tree at once. Any non-Prepared
///   vote persists <see cref="CrossTreeTxPhase.Aborted"/>.</description></item>
///   <item><description><b>Finalize.</b> Fan out
///   <see cref="IAtomicWriteGrain.FinalizeAsync"/> to each prepared participant
///   so it records its per-tree decision and drops/keeps the staged writes, then
///   complete.</description></item>
/// </list>
/// Crash recovery is reminder-driven: a keepalive reminder resumes
/// <see cref="RunCoordinatorAsync"/> from the persisted phase, and every step
/// (prepare, decide, finalize) is idempotent.
/// </summary>
internal sealed class LatticeCrossTreeTxGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IReminderRegistry reminderRegistry,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    ILatticeOriginClusterIdResolver originClusterIdResolver,
    ILogger<LatticeCrossTreeTxGrain> logger,
    [PersistentState("cross-tree-tx", LatticeOptions.StorageProviderName)]
    IPersistentState<CrossTreeTxState> state)
    : TtlGrain<LatticeCrossTreeTxGrain>(context, reminderRegistry, logger), ILatticeCrossTreeTxGrain
{
    private const string KeepaliveReminderName = "cross-tree-tx-keepalive";
    private const string RetentionReminderName = "cross-tree-tx-retention";

    /// <summary>Grain-type label carried on a translated state-write fault.</summary>
    private const string StateWriteGrainType = "cross-tree-tx";

    /// <summary>
    /// How long, from <see cref="CrossTreeTxState.StartedAtTicks"/>, the
    /// coordinator keeps retrying a prepare dispatch that faults before it
    /// decides <see cref="CrossTreeTxPhase.Aborted"/> (issue #2304).
    /// </summary>
    internal static readonly TimeSpan PrepareDecideByDeadline = TimeSpan.FromMinutes(30);

    /// <summary>
    /// Set once a coordinator state write loses an optimistic-concurrency
    /// (ETag) check (issue #3572). The write may have landed, so the cached
    /// ETag is stale and every later write would fail the same way: the
    /// activation has asked to deactivate and fails later commits fast until a
    /// fresh activation reloads the row.
    /// </summary>
    private bool _stateConflicted;

    /// <summary>
    /// Set while the global decision is held in memory but not yet confirmed
    /// durable: from the moment <see cref="PreparePhaseAsync"/> records it until
    /// a decision (or later) write succeeds. <see cref="GetDecisionAsync"/>
    /// interleaves with that write, and a verdict served before it is durable
    /// could be cached by a participant's registry and then contradicted by a
    /// fresh activation that re-decides from the durable Preparing phase (issue
    /// #3572), so an unconfirmed decision is reported as still in flight.
    /// </summary>
    private bool _decisionUnconfirmed;

    /// <summary>
    /// Set once this activation has run (or confirmed) the terminal cleanup, so
    /// an idempotent re-attach to a completed coordinator does not re-register
    /// reminders on every call. A fresh activation starts clear, which is what
    /// lets it re-run the cleanup a conflicted terminal write skipped.
    /// </summary>
    private bool _terminalRetentionEnsured;

    // The keepalive reminder this activation last registered (#6896), whose ETag
    // lets UnregisterKeepaliveAsync drop it without looking it up first.
    private IGrainReminder? _keepaliveReminder;

    /// <summary>This coordinator's key (the cross-tree operationId).</summary>
    private string OperationId => GrainContext.GrainId.Key.ToString()!;

    /// <inheritdoc />
    protected override string TtlReminderName => RetentionReminderName;

    /// <inheritdoc />
    protected override TimeSpan ResolveTtl() => optionsMonitor.CurrentValue.AtomicWriteRetention;

    /// <inheritdoc />
    protected override async Task OnTtlExpiredAsync()
    {
        Logger.LogInformation(
            "Cross-tree saga {OperationId}: retention window expired; clearing state.",
            OperationId);
        await GrainStateWriteFaults.ClearRecoveringConflictAsync(
            state,
            static s => s.Phase == CrossTreeTxPhase.Completed);
    }

    /// <inheritdoc />
    protected override async Task OnOtherReminderAsync(string reminderName, TickStatus status)
    {
        if (reminderName != KeepaliveReminderName) return;

        // A conflicted activation is already deactivating; the next tick lands
        // on a fresh activation that reloads the row (issue #3572).
        if (_stateConflicted) return;

        switch (state.State.Phase)
        {
            case CrossTreeTxPhase.Preparing:
            case CrossTreeTxPhase.Committed:
            case CrossTreeTxPhase.Aborted:
                try
                {
                    await RunCoordinatorAsync();
                }
                catch (Exception ex)
                {
                    Logger.LogWarning(ex,
                        "Cross-tree saga {OperationId} failed on reminder-driven resume.",
                        OperationId);
                }
                break;
            case CrossTreeTxPhase.Completed:
                // A crash between persisting Completed (FinalizePhaseAsync) and
                // arming retention, or a Completed write that landed but
                // reported a conflict (issue #3572), lands here with the
                // keepalive still registered. Arm retention idempotently so the
                // orphaned state is eventually cleared, then unregister the
                // keepalive and deactivate.
                await EnsureTerminalRetentionAsync();
                this.DeactivateOnIdle();
                break;
            case CrossTreeTxPhase.NotStarted:
                await UnregisterKeepaliveAsync();
                this.DeactivateOnIdle();
                break;
        }
    }

    /// <inheritdoc />
    public async Task<CrossTreeAtomicWriteOutcome> CommitAsync(List<LatticeTreeBatch> batches)
    {
        ArgumentNullException.ThrowIfNull(batches);
        ThrowIfStateConflicted();

        // Fail-closed authorization of every leg up front, before any staging,
        // prepare, or memoized-outcome re-attach. Each batch's write keys are
        // authorized as Write and its tombstone-delete keys as Delete against the
        // ORIGINAL caller's identity (RequestContext propagates from the client
        // into this coordinator activation). A single denied leg throws and the
        // saga is never dispatched, so no participant tree is mutated. Zero-cost
        // and non-throwing under the default null gate / system-origin turn.
        await EnforceCrossTreeLegsAsync(batches);

        // Before the schema step, which can store a dead letter: a refused batch leaves nothing, and its operationId stays
        // free. One that has started is never refused, or its staged writes would be left without an end (issue #7192).
        if (state.State.Phase == CrossTreeTxPhase.NotStarted)
            SingleShapeRule.ThrowIfBroken(GrainContext.ActivationServices, batches);

        // Fail-closed schema enforcement / versioning of every leg up front, before
        // any staging or prepare, mirroring the single-tree SetManyAtomicAsync choke
        // point. Each plain whole-value upsert is validated (a reject or, for an
        // all-or-nothing commit, a dead-letter throws and the whole cross-tree write
        // is abandoned before any tree is mutated) and may be value-transformed (e.g.
        // version-envelope stamped); the effective, possibly-rewritten batches then
        // flow into BuildParticipants. Deletes and CRDT-delta legs are not
        // whole-value writes and pass through untouched, exactly as the single-tree
        // path treats them. Zero-cost under the default null interceptor or a
        // system-origin turn.
        batches = await EnforceCrossTreeSchemaAsync(batches);

        // Caller-supplied idempotency: reject a reused operationId whose set of
        // participating trees or keys changed, BEFORE the memoized re-attach below -
        // otherwise an already-completed coordinator would silently replay its
        // original verdict for a different write. This mirrors the single-tree
        // saga's contract, which enforces fingerprint stability for any non-fresh
        // phase (including Completed), not just an in-flight one. A null fingerprint
        // (a vacuous empty-batch commit, or legacy pre-fingerprint state) skips the
        // check and proceeds through the normal idempotent path.
        if (state.State.Phase != CrossTreeTxPhase.NotStarted
            && state.State.Fingerprint is { } persisted)
        {
            var incoming = ComputeFingerprint(BuildParticipants(batches));
            if (!CryptographicOperations.FixedTimeEquals(persisted, incoming))
            {
                throw new LatticeIdempotencyKeyMismatchException(
                    "This cross-tree atomic-write operationId was already submitted with a different set of "
                    + "trees or keys. Reusing an operationId requires the exact same participating trees and "
                    + "the exact same keys. Resubmit the original trees and keys, or use a new operationId.",
                    OperationId);
            }
        }

        // Idempotent re-attach to an already-decided coordinator: return the
        // memoized verdict (or rethrow the original failure) without re-running.
        if (state.State.Phase == CrossTreeTxPhase.Completed)
        {
            // A predecessor's terminal write may have landed and then reported
            // a conflict, skipping retention; a vacuous commit has no keepalive
            // to redo it, so the re-attach arms it idempotently (issue #3572).
            await EnsureTerminalRetentionAsync();
            return MemoizedOutcomeOrThrow();
        }

        if (state.State.Phase == CrossTreeTxPhase.NotStarted)
        {
            var participants = BuildParticipants(batches);

            // Every argument that carries a guard verdict reached on one
            // participating tree across the tree boundary to another is licensed
            // only by the two trees agreeing on cluster identity, and that
            // agreement is a relation BETWEEN two trees' configurations. No
            // per-tree options validator can observe it - it is handed one tree's
            // options at a time - so it is checked here, at the one place in the
            // system that holds every participating tree at once.
            ThrowIfParticipantClusterIdsDisagree(participants);

            // Each sub-saga applies its legs under the prepared scope, which
            // bypasses admission control by design, so a fresh admission is the
            // only place each tree's write-size bounds and admission caps can be
            // applied - and the only place an oversized leg can be refused before
            // anything is staged, as the single-tree atomic entry points do.
            await EnforceParticipantWriteBoundsAsync(participants);

            // Empty cross-tree batch (no trees, or every tree empty): vacuous
            // commit. Nothing to stage, decide, or finalize.
            if (participants.Count == 0)
            {
                state.State.OperationId = OperationId;
                state.State.StartedAtTicks = DateTime.UtcNow.Ticks;
                state.State.Phase = CrossTreeTxPhase.Completed;
                state.State.Outcome = CrossTreeAtomicWriteOutcome.Committed;
                await WriteTerminalCoordinatorStateAsync("vacuous-completed");
                // Arm retention so the persisted vacuous-commit state is
                // eventually cleared. This path never registered a keepalive,
                // so the TTL reminder is the only cleanup trigger.
                await SlideTtlAsync();
                _terminalRetentionEnsured = true;
                return CrossTreeAtomicWriteOutcome.Committed;
            }

            state.State.OperationId = OperationId;
            state.State.StartedAtTicks = DateTime.UtcNow.Ticks;
            state.State.Participants = participants;
            state.State.Fingerprint = ComputeFingerprint(participants);
            state.State.Phase = CrossTreeTxPhase.Preparing;
            await RegisterKeepaliveAsync();
            await WriteCoordinatorStateAsync("preparing");
        }

        await RunCoordinatorAsync();
        return MemoizedOutcomeOrThrow();
    }

    /// <inheritdoc />
    public Task<TxStatus> GetDecisionAsync()
    {
        // A conflicted activation cannot tell whether its last write landed, so
        // it must not answer: the registry maps a failed dial to Indeterminate
        // and caches nothing, and the next dial reaches a fresh activation that
        // answers from the durable row (issue #3572).
        ThrowIfStateConflicted();

        // A decision recorded in memory but not yet confirmed durable is not a
        // decision yet: a registry would cache it, and a fresh activation that
        // re-decides from the durable Preparing phase could reach the opposite
        // verdict (a participant that voted Failed on a transient fault can vote
        // Prepared on re-dispatch). Report it as still in flight.
        if (_decisionUnconfirmed)
        {
            return Task.FromResult(TxStatus.InFlight);
        }

        // The single global decision, read by every participating tree's
        // registry. Committed/Aborted are durable once the coordinator has
        // persisted the phase; Preparing/NotStarted resolve to InFlight so
        // delegated reads see the pre-saga view until the global flip.
        var status = state.State.Phase switch
        {
            CrossTreeTxPhase.Committed => TxStatus.Committed,
            CrossTreeTxPhase.Aborted => TxStatus.Aborted,
            CrossTreeTxPhase.Completed =>
                state.State.Outcome == CrossTreeAtomicWriteOutcome.Committed
                    ? TxStatus.Committed
                    : TxStatus.Aborted,
            _ => TxStatus.InFlight,
        };
        return Task.FromResult(status);
    }

    /// <inheritdoc />
    public Task<bool> IsCompleteAsync() =>
        Task.FromResult(state.State.Phase is CrossTreeTxPhase.Completed or CrossTreeTxPhase.NotStarted);

    /// <summary>
    /// Resumable phase machine. Each branch is idempotent so a coordinator crash
    /// between any two steps is recovered by a re-issued call (direct or
    /// reminder-driven). Advances Preparing -&gt; Committed/Aborted -&gt;
    /// Completed.
    /// </summary>
    private async Task RunCoordinatorAsync()
    {
        if (state.State.Phase == CrossTreeTxPhase.Preparing)
        {
            await PreparePhaseAsync();
        }

        if (state.State.Phase is CrossTreeTxPhase.Committed or CrossTreeTxPhase.Aborted)
        {
            // An earlier decision write on this activation failed without a
            // conflict (so the activation lived on with the decision only in
            // memory). Persist it before any participant is finalized against
            // it, so finalize never acts on a decision a fresh activation might
            // not see.
            if (_decisionUnconfirmed)
            {
                await WriteCoordinatorStateAsync("decision");
                _decisionUnconfirmed = false;
            }

            await FinalizePhaseAsync();
        }
    }

    /// <summary>
    /// Dispatches prepare-and-pause to every participant, collects votes, and
    /// records the single global decision (Committed iff every vote is
    /// Prepared, else Aborted). Idempotent: re-dispatched prepare returns the
    /// participant's already-recorded vote.
    /// </summary>
    private async Task PreparePhaseAsync()
    {
        var participants = state.State.Participants;
        // Canonical (ordinal-sorted, de-duplicated) participant tree-id set
        // stamped onto every sub-saga's terminal records so the
        // receiver-side cross-tree visibility barrier sees an identical
        // participant set on every terminal of this operation.
        var participantTreeIds = CanonicalStringSet.SortedDistinctArray(
            participants.Select(p => p.TreeId));
        var voteTasks = new Task<CrossTreePrepareVote>[participants.Count];
        for (var i = 0; i < participants.Count; i++)
        {
            var p = participants[i];
            var saga = grainFactory.GetGrain<IAtomicWriteGrain>($"{p.TreeId}/{OperationId}");
            using (LatticeStagedKindContext.With(p.ChangeKinds))
            {
                voteTasks[i] = saga.PrepareForCoordinatorAsync(
                    p.TreeId, p.Entries, p.Predicate, OperationId, participantTreeIds, p.EntryDeltas, p.EntryDeletes);
            }
        }

        CrossTreePrepareVote[] votes;
        var pastDeadline = false;
        try
        {
            votes = await Task.WhenAll(voteTasks);
        }
        catch (Exception ex)
        {
            // A participant threw rather than returning a vote (transient
            // routing/storage error). Leave the coordinator in Preparing so the
            // keepalive reminder retries the whole prepare phase idempotently -
            // until the decide-by deadline passes (issue #2304). Past it, a
            // participant that still cannot vote counts as a nack and the
            // saga aborts, so a participant that never answers cannot hold every
            // prepared sibling's staged writes, and this coordinator, forever.
            // Nothing is decided yet, so aborting is always safe; a participant
            // that parks after the abort finalizes itself from its own keepalive.
            if (!IsPastPrepareDeadline())
            {
                Logger.LogWarning(ex,
                    "Cross-tree saga {OperationId} prepare dispatch faulted; will retry.",
                    OperationId);
                throw;
            }

            Logger.LogWarning(ex,
                "Cross-tree saga {OperationId} prepare dispatch faulted past its decide-by deadline; aborting.",
                OperationId);
            pastDeadline = true;
            votes = new CrossTreePrepareVote[voteTasks.Length];
            for (var i = 0; i < voteTasks.Length; i++)
            {
                votes[i] = voteTasks[i].IsCompletedSuccessfully
                    ? voteTasks[i].Result
                    : CrossTreePrepareVote.Failed;
            }
        }

        var anyFailed = false;

        // Route the shipped commit-vs-abort decision through the proven
        // SagaCoordinatorCore: each participating tree's prepare vote is a real
        // participant outcome, so the core (not an inline loop) decides commit
        // vs abort. stackalloc keeps the fold allocation-free for the common
        // small fan-out; the array fallback guards a pathologically wide
        // participant set.
        const int stackThreshold = 64;
        Span<SagaParticipantOutcome> outcomes = votes.Length <= stackThreshold
            ? stackalloc SagaParticipantOutcome[stackThreshold].Slice(0, votes.Length)
            : new SagaParticipantOutcome[votes.Length];
        for (var i = 0; i < votes.Length; i++)
        {
            participants[i].Vote = votes[i];
            if (votes[i] == CrossTreePrepareVote.Failed) anyFailed = true;

            // Prepared is the only affirmative vote; PreconditionFailed and
            // Failed (and any future non-Prepared vote) are a nack, which the
            // core treats as decisive - a single nack aborts the whole batch.
            var outcome = votes[i] == CrossTreePrepareVote.Prepared
                ? SagaParticipantOutcome.PreparedAck
                : SagaParticipantOutcome.PreparedNack;
            SagaCoordinatorCore.OnParticipantResult(outcomes, i, outcome);
        }

        if (SagaCoordinatorCore.Decide(outcomes) == SagaDecision.Commit)
        {
            state.State.Phase = CrossTreeTxPhase.Committed;
            state.State.Outcome = CrossTreeAtomicWriteOutcome.Committed;
        }
        else
        {
            state.State.Phase = CrossTreeTxPhase.Aborted;
            state.State.Outcome = CrossTreeAtomicWriteOutcome.PreconditionFailed;
            state.State.FailureMessage = pastDeadline
                ? $"Cross-tree atomic write '{OperationId}' aborted: a participating tree did not prepare within {PrepareDecideByDeadline}."
                : anyFailed
                    ? $"Cross-tree atomic write '{OperationId}' aborted: a participating tree failed to prepare."
                    : null;
        }

        _decisionUnconfirmed = true;
        await WriteCoordinatorStateAsync("decision");
        _decisionUnconfirmed = false;
    }

    /// <summary>
    /// Whether <see cref="PrepareDecideByDeadline"/> has elapsed since the
    /// saga started. A state with no recorded start never expires.
    /// </summary>
    private bool IsPastPrepareDeadline()
    {
        var started = state.State.StartedAtTicks;
        return started > 0 && DateTime.UtcNow.Ticks - started > PrepareDecideByDeadline.Ticks;
    }

    /// <summary>
    /// Fans out finalize to every prepared participant (commit when the global
    /// decision is Committed, abort otherwise), then marks the coordinator
    /// Completed and arms retention cleanup. Idempotent finalize tolerates a
    /// crash mid-fan-out.
    /// </summary>
    private async Task FinalizePhaseAsync()
    {
        var commit = state.State.Phase == CrossTreeTxPhase.Committed;
        var participants = state.State.Participants;

        await StampDecisionAsync();

        var finalizeTasks = new List<Task>(participants.Count);
        foreach (var p in participants)
        {
            // Only participants that actually parked (voted Prepared) have a
            // staged sub-saga to finalize. A PreconditionFailed/Failed
            // participant already self-terminated; FinalizeAsync would be a
            // no-op but skipping avoids a needless round-trip.
            if (p.Vote != CrossTreePrepareVote.Prepared) continue;
            var saga = grainFactory.GetGrain<IAtomicWriteGrain>($"{p.TreeId}/{OperationId}");
            finalizeTasks.Add(saga.FinalizeAsync(commit));
        }

        await Task.WhenAll(finalizeTasks);

        state.State.Phase = CrossTreeTxPhase.Completed;
        await WriteTerminalCoordinatorStateAsync("completed");

        EmitCompletionMetrics();

        await UnregisterKeepaliveAsync();
        await SlideTtlAsync();
        _terminalRetentionEnsured = true;
    }

    /// <summary>
    /// Stamps the durable decision (issue #4684) and records the stamps on every
    /// prepared participant's cross-tree membership, before any participant
    /// finalizes: so before any terminal of the operation is appended and before
    /// any of its decisions can be purged. The stamps are read once, after the
    /// decision is durable, and persisted, so a re-driven finalize re-records the
    /// same ones. A failure propagates and the keepalive retries the phase.
    /// </summary>
    private async Task StampDecisionAsync()
    {
        if (GrainContext.ActivationServices?.GetService<ICrossTreeDecisionStamper>() is not { } stamper)
        {
            return;
        }

        var participants = state.State.Participants;
        var trees = CanonicalStringSet.SortedDistinctArray(participants.Select(p => p.TreeId));
        if (state.State.DecisionStamps is null || state.State.DecisionSequences is null)
        {
            var stamps = state.State.DecisionStamps ?? new Dictionary<string, long>(
                await stamper.StampAsync(OperationId, trees), StringComparer.Ordinal);

            // Issued pending (#4733): each tree's purge frontier stays below the
            // sequence until it is recorded below, so a frontier read in between
            // never passes the operation. Idempotent while pending.
            var sequences = state.State.DecisionSequences ?? new Dictionary<string, long>(
                await stamper.IssueSequencesAsync(OperationId, trees), StringComparer.Ordinal);
            var (previousStamps, previousSequences) = (state.State.DecisionStamps, state.State.DecisionSequences);
            state.State.DecisionStamps = stamps;
            state.State.DecisionSequences = sequences;
            try
            {
                await WriteCoordinatorStateAsync("decision-stamps");
            }
            catch
            {
                state.State.DecisionStamps = previousStamps;
                state.State.DecisionSequences = previousSequences;
                throw;
            }
        }

        var recorded = state.State.DecisionStamps;
        var recordedSequences = state.State.DecisionSequences;
        var tasks = new List<Task>(participants.Count);
        foreach (var p in participants)
        {
            if (p.Vote != CrossTreePrepareVote.Prepared) continue;
            tasks.Add(grainFactory.GetGrain<IAtomicWriteGrain>($"{p.TreeId}/{OperationId}")
                .RecordCrossTreeDecisionStampsAsync(recorded, recordedSequences));
        }

        await Task.WhenAll(tasks);

        // Every prepared participant's registry now stores the sequences, so the
        // frontier reads them there; a participant that did not prepare stores
        // no decision of the operation to purge.
        await stamper.ConfirmSequencesAsync(OperationId, trees);
    }

    /// <summary>
    /// Persists a terminal (<see cref="CrossTreeTxPhase.Completed"/>) state. A
    /// terminal write that lost an ETag check may still have landed (issue
    /// #3572): the row is re-read and, when the Completed row with this
    /// outcome is durable, the activation is trusted again and the caller's
    /// terminal cleanup (metrics, keepalive, retention) runs exactly once
    /// instead of being skipped by the throw. Otherwise the conflict
    /// propagates and a fresh activation resumes from the durable phase.
    /// </summary>
    private async Task WriteTerminalCoordinatorStateAsync(string phase)
    {
        var outcome = state.State.Outcome;
        try
        {
            await WriteCoordinatorStateAsync(phase);
        }
        catch (Exception ex) when (GrainStateWriteFaults.IsTranslatedConflict(ex))
        {
            if (!await GrainStateWriteFaults.TryConfirmLandedAsync(
                    state, s => s.Phase == CrossTreeTxPhase.Completed && s.Outcome == outcome))
            {
                throw;
            }

            _stateConflicted = false;
            Logger.LogInformation(
                "Cross-tree saga {OperationId}: the conflicted {Phase} state write had landed; completing terminal cleanup.",
                OperationId,
                phase);
        }
    }

    /// <summary>
    /// Runs the terminal cleanup idempotently for a coordinator whose durable
    /// phase is already <see cref="CrossTreeTxPhase.Completed"/>: unregisters
    /// the keepalive and arms (or slides) the retention reminder. Covers a
    /// terminal write that landed and then reported a conflict, and a crash
    /// straight after it. At most once per activation. Completion metrics are
    /// not re-emitted, since this activation cannot tell whether a predecessor
    /// already emitted them.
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
    }

    /// <summary>
    /// Persists the coordinator state, classifying a failed write (issue
    /// #3572). An optimistic-concurrency conflict means the write may have
    /// landed while the cached ETag went stale, so the activation marks itself
    /// conflicted, requests deactivation, and throws a translated
    /// <see cref="LatticeStateWriteFailedException"/>; the caller's retry (or
    /// the keepalive reminder) lands on a fresh activation that reloads the row
    /// and resumes from the durable phase. A fresh activation may re-decide, and
    /// its verdict is NOT guaranteed to match this activation's: a participant
    /// that voted Failed on a transient fault (saturation, shutdown, a
    /// non-conflict state-write fault) leaves its sub-saga in Execute and can
    /// vote Prepared on re-dispatch. That is safe only because no verdict leaves
    /// this activation before it is durable: <see cref="GetDecisionAsync"/>
    /// reports an unconfirmed decision as in flight and throws once the
    /// activation is conflicted, and finalize is never dispatched on an
    /// unconfirmed decision. A decision that did land is re-read by the fresh
    /// activation and never flipped.
    /// </summary>
    private async Task WriteCoordinatorStateAsync(string phase)
    {
        ThrowIfStateConflicted();
        try
        {
            await state.WriteStateAsync();
        }
        catch (Exception ex)
        {
            var translated = GrainStateWriteFaults.Translate(StateWriteGrainType, OperationId, ex);
            if (translated is null)
            {
                throw;
            }

            if (translated.Conflict)
            {
                _stateConflicted = true;
                Logger.LogWarning(
                    ex,
                    "Cross-tree saga {OperationId}: the {Phase} state write lost an optimistic-concurrency check (the write may have landed); deactivating so the next call reloads durable state.",
                    OperationId,
                    phase);
                this.DeactivateOnIdle();
            }

            throw translated;
        }
    }

    /// <summary>
    /// Fails fast once an earlier state write conflicted, so no call drives the
    /// coordinator from this activation's untrusted state.
    /// </summary>
    private void ThrowIfStateConflicted()
    {
        if (_stateConflicted)
        {
            throw GrainStateWriteFaults.ConflictedActivation(StateWriteGrainType, OperationId);
        }
    }

    /// <summary>
    /// Records the cross-tree completion counter, end-to-end duration, and
    /// participant-count histogram, all tagged by the terminal outcome.
    /// </summary>
    private void EmitCompletionMetrics()
    {
        var committed = state.State.Outcome == CrossTreeAtomicWriteOutcome.Committed;
        var outcomeTag = committed ? "committed" : "precondition_failed";
        var treeCount = state.State.Participants.Count;
        var elapsedMs = state.State.StartedAtTicks > 0
            ? Math.Max(0, (DateTime.UtcNow.Ticks - state.State.StartedAtTicks) / (double)TimeSpan.TicksPerMillisecond)
            : 0d;

        LatticeMetrics.CrossTreeAtomicWriteCompleted.Add(1,
            new KeyValuePair<string, object?>(LatticeMetrics.TagOutcome, outcomeTag),
            new KeyValuePair<string, object?>(LatticeMetrics.TagTreeCount, treeCount),
            LatticeTenantLabel.Platform);
        LatticeMetrics.CrossTreeAtomicWriteDuration.Record(elapsedMs,
            new KeyValuePair<string, object?>(LatticeMetrics.TagOutcome, outcomeTag),
            LatticeTenantLabel.Platform);
        LatticeMetrics.CrossTreeAtomicWriteParticipants.Record(treeCount,
            new KeyValuePair<string, object?>(LatticeMetrics.TagOutcome, outcomeTag),
            LatticeTenantLabel.Platform);
    }

    /// <summary>
    /// Returns the memoized terminal outcome, or rethrows the recorded failure
    /// for a saga that aborted on a genuine write failure (as opposed to a
    /// precondition miss).
    /// </summary>
    private CrossTreeAtomicWriteOutcome MemoizedOutcomeOrThrow()
    {
        if (state.State.FailureMessage is { } failure)
        {
            throw new InvalidOperationException(failure);
        }
        return state.State.Outcome ?? CrossTreeAtomicWriteOutcome.Committed;
    }

    private static readonly ILatticeAccessGate CrossTreeNullGateFallback = new NullLatticeAccessGate();

    /// <summary>
    /// Fail-closed per-leg authorization for a cross-tree atomic write. Resolves
    /// the caller subject once per participating tree and authorizes every write
    /// key (<see cref="LatticeOperation.Write"/>) and every tombstone-delete key
    /// (<see cref="LatticeOperation.Delete"/>) before the saga is dispatched, so a
    /// single denied leg aborts the whole cross-tree commit before any tree is
    /// mutated. Short-circuits with no allocation and no subject resolution under
    /// the default null gate or a system-origin turn.
    /// </summary>
    private async Task EnforceCrossTreeLegsAsync(List<LatticeTreeBatch> batches)
    {
        var gate = GrainContext.ActivationServices.GetService<ILatticeAccessGate>() ?? CrossTreeNullGateFallback;
        if (LatticeAccessGateEnforcement.SkipsEnforcement(gate))
        {
            return;
        }

        var membership = GrainContext.ActivationServices.GetService<ILatticeMembershipContext>();
        foreach (var batch in batches)
        {
            // Null / empty tree ids and null entry lists are rejected with a
            // precise ArgumentException by BuildParticipants, which runs before
            // any write; skip them here so enforcement never authorizes a
            // malformed leg.
            if (string.IsNullOrEmpty(batch.TreeId) || batch.Entries is null || batch.Entries.Count == 0)
            {
                continue;
            }

            List<string>? writeKeys = null;
            List<string>? deleteKeys = null;
            for (var i = 0; i < batch.Entries.Count; i++)
            {
                var key = batch.Entries[i].Key;
                if (key is null)
                {
                    continue;
                }

                var isDelete = batch.EntryDeletes is { } deletes && i < deletes.Count && deletes[i];
                if (isDelete)
                {
                    (deleteKeys ??= []).Add(key);
                }
                else
                {
                    (writeKeys ??= []).Add(key);
                }
            }

            if (writeKeys is not null)
            {
                await LatticeAccessGateEnforcement.EnforceManyPointsAsync(
                    gate, membership, batch.TreeId, LatticeOperation.Write, writeKeys, CancellationToken.None);
            }

            if (deleteKeys is not null)
            {
                await LatticeAccessGateEnforcement.EnforceManyPointsAsync(
                    gate, membership, batch.TreeId, LatticeOperation.Delete, deleteKeys, CancellationToken.None);
            }
        }
    }

    private static readonly ILatticeWriteInterceptor CrossTreeNullWriteInterceptorFallback =
        new NullLatticeWriteInterceptor();

    /// <summary>
    /// Applies the registered write interceptor (schema enforcement / versioning) to
    /// every leg of a cross-tree atomic write before the saga is dispatched, and
    /// returns the effective batches. Mirrors the single-tree
    /// <c>SetManyAtomicAsync</c> choke point: only plain whole-value upserts are
    /// intercepted (with <c>atomic: true</c>, so a rejected or dead-lettered entry
    /// throws and aborts the whole commit before any tree is mutated), while
    /// tombstone-delete and CRDT-delta entries pass through untouched. A leg whose
    /// values were transformed is rebuilt with the substituted values at their
    /// original positions; otherwise the caller's batch is preserved. Short-circuits
    /// with no allocation under the default null interceptor or a system-origin turn
    /// the interceptor has not opted into.
    /// </summary>
    private async Task<List<LatticeTreeBatch>> EnforceCrossTreeSchemaAsync(List<LatticeTreeBatch> batches)
    {
        var interceptor = GrainContext.ActivationServices.GetService<ILatticeWriteInterceptor>()
            ?? CrossTreeNullWriteInterceptorFallback;
        if (LatticeWriteInterceptorEnforcement.Skips(interceptor))
        {
            return batches;
        }

        List<LatticeTreeBatch>? rewritten = null;
        for (var b = 0; b < batches.Count; b++)
        {
            var batch = batches[b];

            // Null / empty tree ids and null entry lists are rejected with a precise
            // ArgumentException by BuildParticipants, which runs after this; skip them
            // here so interception never inspects a malformed leg.
            if (string.IsNullOrEmpty(batch.TreeId) || batch.Entries is null || batch.Entries.Count == 0)
            {
                rewritten?.Add(batch);
                continue;
            }

            // Collect the plain whole-value upserts (skip tombstone-deletes, which
            // carry no value, and CRDT-delta entries, which are a delta apply rather
            // than a whole-value write; this cross-tree pass covers only whole-value
            // upserts), remembering each one's original index.
            List<KeyValuePair<string, byte[]>>? writes = null;
            List<int>? writeIndices = null;
            for (var i = 0; i < batch.Entries.Count; i++)
            {
                if (batch.Entries[i].Key is null)
                {
                    continue;
                }

                var isDelete = batch.EntryDeletes is { } deletes && i < deletes.Count && deletes[i];
                var isDelta = batch.EntryDeltas is { } deltas && i < deltas.Count && deltas[i] is not null;
                if (isDelete || isDelta)
                {
                    continue;
                }

                (writes ??= []).Add(batch.Entries[i]);
                (writeIndices ??= []).Add(i);
            }

            if (writes is null)
            {
                rewritten?.Add(batch);
                continue;
            }

            var effective = await LatticeWriteInterceptorEnforcement.InterceptEntriesAsync(
                interceptor, batch.TreeId, LatticeOperation.Write, writes, atomic: true, CancellationToken.None);

            if (ReferenceEquals(effective, writes))
            {
                // No entry was transformed: keep the caller's batch verbatim. (An
                // atomic-batch reject / dead-letter already threw above.)
                rewritten?.Add(batch);
                continue;
            }

            // At least one value was transformed. The atomic-batch contract keeps the
            // returned list the same length and order as the input, so effective[w]
            // aligns with writeIndices[w]. Rebuild the leg with the substituted values
            // at their original positions, leaving deletes / deltas / predicate intact.
            rewritten ??= CopyPrefixBatches(batches, b);
            var newEntries = new List<KeyValuePair<string, byte[]>>(batch.Entries);
            for (var w = 0; w < writeIndices!.Count; w++)
            {
                newEntries[writeIndices[w]] = effective[w];
            }

            rewritten.Add(batch with { Entries = newEntries });
        }

        return rewritten ?? batches;
    }

    private static List<LatticeTreeBatch> CopyPrefixBatches(List<LatticeTreeBatch> batches, int count)
    {
        var copy = new List<LatticeTreeBatch>(batches.Count);
        for (var i = 0; i < count; i++)
        {
            copy.Add(batches[i]);
        }

        return copy;
    }

    /// <summary>
    /// Rejects a cross-tree saga whose participating trees do not all resolve
    /// the same origin cluster id, before anything is staged, persisted, or
    /// dispatched.
    /// <para>
    /// <b>Why here and nowhere else.</b> Cross-cluster reasoning across this
    /// system repeatedly takes the form "the guard holds on T1, therefore the
    /// entry is safe on T2", and that step is licensed only by
    /// <c>ClusterId(T1) == ClusterId(T2)</c>. The property was assumed by those
    /// arguments, asserted in prose by
    /// <c>LatticeReplicationOptions</c>'s validator, and checked by nothing:
    /// the validator is structurally unable to check it, because a relation
    /// between two trees' configurations is not observable from one tree's
    /// options instance. The coordinator's admission point is the first place a
    /// participant set exists, so it is where the relation becomes expressible.
    /// </para>
    /// <para>
    /// <b>Why this is not a no-op on a core-only host.</b> The check is on
    /// <em>agreement</em>, not on any particular value, so the core default
    /// resolver's uniform <see cref="string.Empty"/> satisfies it for every
    /// tree and a single-cluster deployment is unaffected. That is the correct
    /// verdict rather than a vacuous pass: a host with no replication configured
    /// genuinely has one cluster identity, and every transitivity argument the
    /// premise licenses is sound there.
    /// </para>
    /// <para>
    /// <b>Why only on the fresh-admission path.</b> A resumed or re-attached
    /// saga has already been admitted, and its participants are mid-flight with
    /// staged writes parked in hidden buckets. Re-checking there would let a
    /// configuration edit made after prepare strand a saga that must still be
    /// driven to a terminal decision, which is strictly worse than the drift it
    /// would report.
    /// </para>
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// Two participating trees resolve different cluster ids.
    /// </exception>
    private void ThrowIfParticipantClusterIdsDisagree(List<CrossTreeParticipant> participants)
    {
        if (participants.Count < 2) return;

        var expected = originClusterIdResolver.Resolve(participants[0].TreeId);
        for (var i = 1; i < participants.Count; i++)
        {
            var actual = originClusterIdResolver.Resolve(participants[i].TreeId);
            if (string.Equals(expected, actual, StringComparison.Ordinal)) continue;

            throw new InvalidOperationException(
                $"Cross-tree saga '{OperationId}' spans trees that resolve different origin cluster ids: "
                + $"tree '{participants[0].TreeId}' resolves '{expected}' but tree "
                + $"'{participants[i].TreeId}' resolves '{actual}'. Every tree in one cross-tree "
                + "transaction must resolve the same cluster id, because the protocol carries a guard "
                + "verdict reached on one participating tree across the tree boundary to another and that "
                + "step is sound only when the two agree on cluster identity. This is a configuration "
                + "fault: LatticeReplicationOptions.ClusterId is a per-tree option, so a named override "
                + "for one participating tree silently defeats the cluster-wide value the other trees "
                + "inherit. Configure ClusterId cluster-wide (AddLatticeReplication does this) and remove "
                + "the per-tree override, or do not span these trees in one cross-tree write.");
        }
    }

    /// <summary>
    /// Applies every participating tree's optional write-size bounds
    /// (<see cref="LatticeOptions.MaxKeyLength"/> /
    /// <see cref="LatticeOptions.MaxValueSizeBytes"/>) and admission caps
    /// (<see cref="LatticeOptions.MaxLiveKeys"/> /
    /// <see cref="LatticeOptions.MaxEstimatedBytes"/>, plus the advisory
    /// ceilings) on a fresh admission, before anything is staged, persisted, or
    /// dispatched - the checks the single-tree <c>SetManyAtomicAsync</c> entry
    /// points apply. Every tree's size bounds are checked before any tree's caps,
    /// so an oversized leg is always reported as the
    /// <see cref="ArgumentException"/> it is. A tree whose slice only deletes is
    /// not admission-checked, because deletes can only shrink it.
    /// <para>
    /// Without this a cross-tree write was the one batch write that never met a
    /// cap: the sub-sagas apply their legs under the prepared scope, which
    /// bypasses admission control, and an oversized leg surfaced only once the
    /// sagas were running, as an <see cref="InvalidOperationException"/> after
    /// the prepare had been staged and rolled back.
    /// </para>
    /// <para>
    /// Like the single-tree check, a cap is compared against the tree's cached
    /// storage-usage aggregate, never a per-write fan-out, and fails open when
    /// that aggregate cannot be read. With all four options unset (the default)
    /// it costs no grain call.
    /// </para>
    /// </summary>
    /// <exception cref="ArgumentException">A key or value exceeds its tree's bound.</exception>
    /// <exception cref="LatticeQuotaExceededException">A tree with an upsert leg has reached an enforcing cap.</exception>
    private async Task EnforceParticipantWriteBoundsAsync(List<CrossTreeParticipant> participants)
    {
        foreach (var participant in participants)
        {
            ValidateParticipantWriteSize(participant, optionsMonitor.Get(participant.TreeId));
        }

        foreach (var participant in participants)
        {
            if (HasUpsertLeg(participant))
            {
                await EnforceParticipantAdmissionAsync(participant.TreeId, optionsMonitor.Get(participant.TreeId));
            }
        }
    }

    private static void ValidateParticipantWriteSize(CrossTreeParticipant participant, LatticeOptions options)
    {
        if (options.MaxKeyLength is null && options.MaxValueSizeBytes is null)
        {
            return;
        }

        foreach (var (key, value) in participant.Entries)
        {
            if (options.MaxKeyLength is { } maxKeyLength && key.Length > maxKeyLength)
            {
                throw new ArgumentException(
                    $"Key length {key.Length} in the cross-tree batch for tree '{participant.TreeId}' exceeds the configured LatticeOptions.MaxKeyLength of {maxKeyLength}.",
                    "batches");
            }

            if (options.MaxValueSizeBytes is { } maxValueSizeBytes && value.Length > maxValueSizeBytes)
            {
                throw new ArgumentException(
                    $"Value size {value.Length} bytes in the cross-tree batch for tree '{participant.TreeId}' exceeds the configured LatticeOptions.MaxValueSizeBytes of {maxValueSizeBytes}.",
                    "batches");
            }
        }
    }

    private static bool HasUpsertLeg(CrossTreeParticipant participant)
    {
        if (participant.EntryDeletes is not { } deletes)
        {
            return participant.Entries.Count > 0;
        }

        for (var i = 0; i < participant.Entries.Count; i++)
        {
            if (i >= deletes.Count || !deletes[i])
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The last complete (non-partial) admission figures read for each
    /// participating tree on this activation, as live keys and estimated bytes.
    /// Activation state only; see <see cref="EnforceParticipantAdmissionAsync"/>.
    /// </summary>
    private readonly Dictionary<string, (long LiveKeys, long EstimatedBytes)> _lastAdmissionSamples = new(StringComparer.Ordinal);

    private async Task EnforceParticipantAdmissionAsync(string treeId, LatticeOptions options)
    {
        // Foreign-origin (replication) and prepared (saga) turns bypass admission
        // control everywhere, exactly as LatticeGrain.EnforceAdmissionControl does.
        if (LatticeOriginContext.Current is not null || LatticePreparedContext.Current)
        {
            return;
        }

        var maxKeys = options.MaxLiveKeys;
        var maxBytes = options.MaxEstimatedBytes;
        var advisoryKeys = options.AdmissionAdvisoryLiveKeys;
        var advisoryBytes = options.AdmissionAdvisoryBytes;
        if (maxKeys is null && maxBytes is null && advisoryKeys is null && advisoryBytes is null)
        {
            return;
        }

        TreeStorageUsageReport report;
        try
        {
            report = await grainFactory
                .GetGrain<ILatticeStorageUsage>(treeId)
                .GetReportAsync(forceRefresh: false, CancellationToken.None);
        }
        catch (Exception ex)
        {
            // Fail open, as the single-tree check does: a transient aggregator
            // fault must never block or fail a write.
            Logger.LogDebug(ex,
                "Cross-tree saga {OperationId}: storage-usage aggregate for tree {TreeId} was unavailable; admission failing open.",
                OperationId, treeId);
            return;
        }

        var liveKeys = report.LiveKeys;
        var estimatedBytes = report.TotalBytes;

        // A partial report is a lower bound: a surface that did not answer
        // contributes nothing to it. Comparing a cap against it could admit a
        // write past the cap (issue #6017), so against a complete sample this
        // activation already holds for the tree each figure is the larger of
        // the two: never lower than the complete reading, and still following
        // growth the lower bound already shows (as LatticeGrain's single-tree
        // check does). With no such sample it is still the best figure
        // available and is used as before.
        if (report.Partial && _lastAdmissionSamples.TryGetValue(treeId, out var previous))
        {
            liveKeys = Math.Max(previous.LiveKeys, liveKeys);
            estimatedBytes = Math.Max(previous.EstimatedBytes, estimatedBytes);
        }
        else if (!report.Partial)
        {
            _lastAdmissionSamples[treeId] = (liveKeys, estimatedBytes);
        }

        if (advisoryKeys is { } advK && liveKeys >= advK)
        {
            LatticeMetrics.AdmissionWouldReject.Add(1, new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId), LatticeMetrics.DimensionKeys, LatticeTenantLabel.ForTree(treeId));
        }
        if (advisoryBytes is { } advB && estimatedBytes >= advB)
        {
            LatticeMetrics.AdmissionWouldReject.Add(1, new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId), LatticeMetrics.DimensionBytes, LatticeTenantLabel.ForTree(treeId));
        }

        if (maxKeys is { } capKeys && liveKeys >= capKeys)
        {
            LatticeMetrics.AdmissionRejected.Add(1, new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId), LatticeMetrics.DimensionKeys, LatticeTenantLabel.ForTree(treeId));
            throw new LatticeQuotaExceededException(
                $"Cross-tree write to tree '{treeId}' rejected: live key count {liveKeys} has reached the configured LatticeOptions.MaxLiveKeys cap of {capKeys}.",
                treeId, LatticeQuotaExceededException.KeysDimension, liveKeys, capKeys);
        }
        if (maxBytes is { } capBytes && estimatedBytes >= capBytes)
        {
            LatticeMetrics.AdmissionRejected.Add(1, new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId), LatticeMetrics.DimensionBytes, LatticeTenantLabel.ForTree(treeId));
            throw new LatticeQuotaExceededException(
                $"Cross-tree write to tree '{treeId}' rejected: estimated footprint {estimatedBytes} bytes has reached the configured LatticeOptions.MaxEstimatedBytes cap of {capBytes} bytes.",
                treeId, LatticeQuotaExceededException.BytesDimension, estimatedBytes, capBytes);
        }
    }

    /// <summary>
    /// Defensively deep-copies the caller's batches into persistable
    /// participants: distinct, non-empty tree ids, distinct keys within each
    /// tree's slice, cloned entry lists and value buffers, and a stable
    /// submission order (sorted by tree id) so the fingerprint is
    /// order-independent. Empty per-tree slices are dropped.
    /// <para>
    /// A duplicate key within one tree's slice is rejected here, before the
    /// coordinator persists <see cref="CrossTreeTxPhase.Preparing"/> or registers
    /// its keepalive. The participant sub-saga rejects the same batch
    /// deterministically, so admitting it would leave the coordinator re-dispatching
    /// a prepare that can never succeed on every keepalive tick, with the other
    /// trees' sub-sagas parked on it indefinitely (issue #3756).
    /// </para>
    /// </summary>
    private static List<CrossTreeParticipant> BuildParticipants(List<LatticeTreeBatch> batches)
    {
        var seen = new HashSet<string>(batches.Count, StringComparer.Ordinal);
        var seenKeys = new HashSet<string>(StringComparer.Ordinal);
        var result = new List<CrossTreeParticipant>(batches.Count);
        foreach (var batch in batches)
        {
            if (string.IsNullOrEmpty(batch.TreeId))
                throw new ArgumentException("Cross-tree batch contains a null or empty tree id.", nameof(batches));
            if (!seen.Add(batch.TreeId))
                throw new ArgumentException(
                    $"Cross-tree batch contains duplicate tree id '{batch.TreeId}'.", nameof(batches));
            if (batch.Entries is null)
                throw new ArgumentException(
                    $"Cross-tree batch for tree '{batch.TreeId}' has a null entries list.", nameof(batches));
            if (batch.Entries.Count == 0) continue;

            seenKeys.Clear();
            var entries = new List<KeyValuePair<string, byte[]>>(batch.Entries.Count);
            for (var i = 0; i < batch.Entries.Count; i++)
            {
                var (key, value) = batch.Entries[i];
                var isDelete = batch.EntryDeletes is { } d && i < d.Count && d[i];
                if (key is null)
                    throw new ArgumentException(
                        $"Cross-tree batch for tree '{batch.TreeId}' contains a null key.", nameof(batches));
                if (!seenKeys.Add(key))
                    throw new ArgumentException(
                        $"Cross-tree batch for tree '{batch.TreeId}' contains duplicate key '{key}'.",
                        nameof(batches));
                if (value is null && !isDelete)
                    throw new ArgumentException(
                        $"Cross-tree batch for tree '{batch.TreeId}' contains a null value for key '{key}'.",
                        nameof(batches));
                // A delete entry carries an empty (non-null) value buffer so it
                // rides the same prepared-write fan-out as the upserts; the
                // explicit per-entry delete channel (not value-nullness) is what
                // turns it into a tombstone at the leaf.
                var cloned = value is null ? Array.Empty<byte>() : (byte[])value.Clone();
                entries.Add(new KeyValuePair<string, byte[]>(key, cloned));
            }

            // Carry the optional per-entry author-delta list (flag-CRDT
            // membership rows) verbatim, aligned 1:1 with the cloned entries.
            // Defensively copied so the persisted participant never aliases the
            // caller's list/buffers. Null when the batch supplied no deltas
            // (every plain Set / SetWhere batch), which keeps a value-only
            // cross-tree write byte-identical to the pre-existing path.
            List<byte[]?>? entryDeltas = null;
            if (batch.EntryDeltas is { } sourceDeltas && sourceDeltas.Exists(static d => d is not null))
            {
                entryDeltas = new List<byte[]?>(entries.Count);
                for (var i = 0; i < entries.Count; i++)
                {
                    var delta = i < sourceDeltas.Count ? sourceDeltas[i] : null;
                    entryDeltas.Add(delta is null ? null : (byte[])delta.Clone());
                }
            }

            // Carry the optional per-entry delete (tombstone) channel verbatim,
            // aligned 1:1 with the cloned entries. Defensively copied; null when
            // the batch had no deletes (every plain upsert-only batch), which
            // keeps a value-only cross-tree write byte-identical.
            List<bool>? entryDeletes = null;
            if (batch.EntryDeletes is { } sourceDeletes && sourceDeletes.Exists(static d => d))
            {
                entryDeletes = new List<bool>(entries.Count);
                for (var i = 0; i < entries.Count; i++)
                {
                    entryDeletes.Add(i < sourceDeletes.Count && sourceDeletes[i]);
                }
            }

            result.Add(new CrossTreeParticipant
            {
                TreeId = batch.TreeId,
                Entries = entries,
                Predicate = batch.Predicate,
                EntryDeltas = entryDeltas,
                EntryDeletes = entryDeletes,
                ChangeKinds = batch.ChangeKinds is { } kinds ? new(kinds, StringComparer.Ordinal) : null,
            });
        }

        result.Sort(static (a, b) => string.CompareOrdinal(a.TreeId, b.TreeId));
        return result;
    }

    /// <summary>
    /// Stable fingerprint over the participating tree set and each tree's sorted
    /// key set. A re-submit with a different tree-set or key-set is rejected.
    /// Values are intentionally excluded (the contract pins the addressed keys,
    /// not their payloads).
    /// <para>
    /// Internal rather than private so the microbenchmark suite and its
    /// fingerprint-stability fixture can drive the real implementation instead
    /// of a copy that could drift from it.
    /// </para>
    /// </summary>
    internal static byte[] ComputeFingerprint(List<CrossTreeParticipant> participants)
    {
        // Once-or-twice-per-saga, so not a hot path, but avoid the MemoryStream
        // growth + per-length BitConverter arrays + disposable hash object by
        // streaming directly into an IncrementalHash with a reusable 4-byte
        // little-endian length prefix.
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        Span<byte> lenPrefix = stackalloc byte[4];

        // One rental covers every participant. The previous shape allocated a
        // fresh string[] per participant inside the loop, so a saga spanning N
        // trees paid N transient arrays; the window is sized to the widest
        // participant once and reused across the loop instead. It is pure
        // scratch - read only by the append below - so it never escapes.
        var widest = 0;
        foreach (var p in participants)
        {
            if (p.Entries.Count > widest) widest = p.Entries.Count;
        }

        var rented = System.Buffers.ArrayPool<string>.Shared.Rent(widest);
        try
        {
            foreach (var p in participants)
            {
                IncrementalHashFraming.AppendLengthPrefixed(hash, p.TreeId, lenPrefix);
                var count = p.Entries.Count;
                for (var i = 0; i < count; i++) rented[i] = p.Entries[i].Key;
                var keys = rented.AsSpan(0, count);
                keys.Sort(OrdinalStringOrder.Comparison);
                BinaryPrimitives.WriteInt32LittleEndian(lenPrefix, count);
                hash.AppendData(lenPrefix);
                foreach (var key in keys)
                {
                    IncrementalHashFraming.AppendLengthPrefixed(hash, key, lenPrefix);
                }
            }
            return hash.GetHashAndReset();
        }
        finally
        {
            // Cleared because the window holds string references the pool would
            // otherwise keep alive; only the written prefix, which is the widest
            // participant's key count.
            Array.Clear(rented, 0, widest);
            System.Buffers.ArrayPool<string>.Shared.Return(rented);
        }
    }

    private async Task RegisterKeepaliveAsync()
    {
        try
        {
            _keepaliveReminder = await ReminderRegistry.RegisterOrUpdateReminder(
                callingGrainId: GrainContext.GrainId,
                reminderName: KeepaliveReminderName,
                dueTime: TimeSpan.FromMinutes(1),
                period: TimeSpan.FromMinutes(1));
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Cross-tree saga {OperationId}: failed to register keepalive reminder (non-fatal).",
                OperationId);
        }
    }

    private async Task UnregisterKeepaliveAsync()
    {
        try
        {
            // #6896: drop the handle this activation registered without looking
            // it up first, as AtomicWriteGrain does; a resumed activation holds
            // no handle, and a refused drop falls back to the lookup.
            var held = _keepaliveReminder;
            _keepaliveReminder = null;
            if (held is not null)
            {
                try
                {
                    await ReminderRegistry.UnregisterReminder(GrainContext.GrainId, held);
                    return;
                }
                catch (Exception ex)
                {
                    Logger.LogDebug(ex,
                        "Cross-tree saga {OperationId}: the registered keepalive handle was refused; looking the reminder up.",
                        OperationId);
                }
            }

            var reminder = await ReminderRegistry.GetReminder(GrainContext.GrainId, KeepaliveReminderName);
            if (reminder is not null)
            {
                await ReminderRegistry.UnregisterReminder(GrainContext.GrainId, reminder);
            }
        }
        catch (Exception ex)
        {
            Logger.LogWarning(ex,
                "Cross-tree saga {OperationId}: failed to unregister keepalive reminder (non-fatal).",
                OperationId);
        }
    }
}
