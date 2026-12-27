using Orleans.Concurrency;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Saga decision registry for a tree: a single grain, or one grain per registry
/// shard when transaction ids are sharded (see the key format below). For each
/// atomic-write saga it is the single tree-wide linearization point for the
/// commit/abort decision: the decision lives on exactly one registry grain, the
/// one the saga's transaction id routes to.
/// <para>
/// During an atomic-write saga the per-leaf prepared mutations sit in
/// each touched leaf's pending-tx bucket and are hidden from readers
/// by the leaf read-path filter. Once every prepare has succeeded the
/// saga grain calls <see cref="MarkCommittedAsync"/> on this registry
/// <b>before</b> beginning the commit-terminal fan-out. Conversely,
/// when the saga aborts mid-execute the saga grain calls
/// <see cref="MarkAbortedAsync"/> before fanning out abort terminals.
/// The registry write is the single moment at which the saga becomes
/// visible to readers tree-wide; the subsequent terminal fan-out is
/// best-effort lazy garbage collection of the per-leaf pending bucket.
/// </para>
/// <para>
/// Readers in <c>BPlusLeafGrain</c> consult the registry whenever a
/// requested key has an entry in the leaf's pending-tx bucket: a
/// <see cref="TxStatus.Committed"/> outcome surfaces the prepared
/// (post-saga) value, while both <see cref="TxStatus.Aborted"/> and
/// <see cref="TxStatus.InFlight"/> fall through to the pre-saga value - the
/// committed per-key state the leaf holds in its per-activation entry cache,
/// outside the pending bucket - and <see cref="TxStatus.Indeterminate"/>
/// (the registry can no longer say whether the saga committed) hides the
/// key. Treating <c>InFlight</c> as
/// equivalent to <c>Aborted</c> at read time is the strict-isolation
/// rule that gives the saga its all-or-nothing visibility: until the
/// registry has flipped to <c>Committed</c>, the prepared bucket is
/// invisible and readers continue to see the pre-saga state.
/// </para>
/// <para>
/// Group commit (issue #3475): the mutating calls and the per-transaction
/// reads are <see cref="AlwaysInterleaveAttribute"/>, so they are admitted
/// while a state write is outstanding. Mutations that arrive during a write
/// are carried together by the next one, and every mutating call still
/// returns only after a write that includes its mutation is durable. Reads
/// are read-committed: a read that would depend on a not-yet-durable
/// mutation waits for that write, and recomputes if it failed. The
/// tree-wide snapshots and <see cref="ObserveCrossTreeInFlightAsync"/> stay
/// non-interleaved and apply the same barrier.
/// </para>
/// <para>
/// Key format: <c>{treeId}</c> for the legacy (unsharded) registry, and
/// <c>_lattice_txshard_{shard}_{treeId}</c> for registry shard
/// <c>{shard}</c> (canonical decimal, <c>0</c> to <c>255</c>). Routing is a
/// pure function of the transaction id: an id minted while
/// <see cref="LatticeOptions.TxRegistryShardCount"/> is above one carries its
/// shard index and routes to that shard's key, and any other id routes to the
/// legacy key. Tree-wide operations (snapshots, the decisions revision, the
/// cross-tree in-flight observation, cursor pins) cover every shard key below
/// the tree's durable shard high-water mark, plus the legacy key.
/// </para>
/// </summary>
[Alias(TypeAliases.ITxRegistryGrain)]
internal interface ITxRegistryGrain : IGrainWithStringKey
{
    /// <summary>
    /// Atomically records that the saga identified by <paramref name="txid"/>
    /// has committed. Idempotent: repeated calls with the same
    /// <paramref name="txid"/> are no-ops, including against a committed
    /// decision <see cref="ForgetAsync"/> has already tombstoned (the tombstone
    /// is left in place). Throws
    /// <see cref="InvalidOperationException"/> if the saga was previously
    /// recorded as <see cref="TxStatus.Aborted"/> and that decision has not
    /// been tombstoned. A commit against a tombstoned abort is instead treated
    /// as a new authoritative outcome: the tombstone and the stale decision are
    /// cleared and <see cref="TxStatus.Committed"/> is recorded. Once a
    /// forgotten decision has been removed from the registry there is nothing
    /// left to conflict with, and the call records a first decision.
    /// </summary>
    [AlwaysInterleave]
    Task MarkCommittedAsync(Guid txid);

    /// <summary>
    /// Atomically records that the saga identified by <paramref name="txid"/>
    /// has aborted. Idempotent: repeated calls with the same
    /// <paramref name="txid"/> are no-ops, including against an aborted
    /// decision <see cref="ForgetAsync"/> has already tombstoned (the tombstone
    /// is left in place). Throws
    /// <see cref="InvalidOperationException"/> if the saga was previously
    /// recorded as <see cref="TxStatus.Committed"/> and that decision has not
    /// been tombstoned. An abort against a tombstoned commit is instead treated
    /// as a new authoritative outcome: the tombstone and the stale decision are
    /// cleared and <see cref="TxStatus.Aborted"/> is recorded. Once a
    /// forgotten decision has been removed from the registry there is nothing
    /// left to conflict with, and the call records a first decision.
    /// </summary>
    [AlwaysInterleave]
    Task MarkAbortedAsync(Guid txid);

    /// <summary>
    /// Registers that the cross-tree sub-saga identified by
    /// <paramref name="txid"/> delegates its commit/abort decision to the
    /// coordinator grain keyed by <paramref name="coordinatorKey"/>. Called
    /// when a participating tree's saga parks in
    /// <see cref="AtomicWritePhase.Prepared"/>. While the delegation is active
    /// and no local terminal decision has been recorded, every status query for
    /// <paramref name="txid"/> resolves against the coordinator's single global
    /// decision (caching the verdict locally once terminal), so the cross-tree
    /// batch flips visibility on this tree at the exact moment the coordinator
    /// decides. Idempotent: a repeat with the same
    /// <paramref name="coordinatorKey"/> is a no-op; a repeat after the local
    /// decision was already recorded is ignored.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The txid is already delegated through
    /// <see cref="RegisterReceiverDecisionAuthorityAsync"/>. The two delegation
    /// maps must stay disjoint per transaction id, because a txid in both has
    /// two coordinators for one decision and every consumer resolves it from
    /// whichever map it probes first. Nothing is mutated when this throws.
    /// </exception>
    [AlwaysInterleave]
    Task RegisterExternalDecisionAuthorityAsync(Guid txid, string coordinatorKey);

    /// <summary>
    /// Durably records that sub-saga <paramref name="txid"/> belongs to the
    /// cross-tree atomic write <paramref name="operationId"/> over
    /// <paramref name="participants"/> (issue #4683). Called before the
    /// sub-saga parks prepared, so it precedes every terminal of the saga. The
    /// record lives exactly as long as the sub-saga's decision is stored, so a
    /// snapshot export can name the operation on the decision row it ships.
    /// Idempotent; the first recording wins. Only a host with replication
    /// enabled calls it, since replication is the record's only reader (#5073).
    /// </summary>
    [AlwaysInterleave]
    Task RecordCrossTreeMembershipAsync(Guid txid, string operationId, IReadOnlyList<string> participants);

    /// <summary>
    /// The cross-tree membership recorded for each of <paramref name="txids"/>
    /// that has one (issue #4683). A txid with none is absent from the result.
    /// </summary>
    [AlwaysInterleave]
    Task<Dictionary<Guid, CrossTreeMembership>> GetCrossTreeMembershipsAsync(IReadOnlyList<Guid> txids);

    /// <summary>
    /// Records the decision stamps of the cross-tree write sub-saga
    /// <paramref name="txid"/> belongs to (issue #4684) on its cross-tree
    /// membership. The first recorded stamps stand; a sub-saga with no
    /// membership is left unchanged. Durable before it returns.
    /// </summary>
    [AlwaysInterleave]
    Task RecordCrossTreeDecisionStampsAsync(
        Guid txid, IReadOnlyDictionary<string, long> stamps, IReadOnlyDictionary<string, long>? sequences = null);

    /// <summary>
    /// The lowest decision sequence of this tree among the cross-tree
    /// sub-sagas whose decision this registry still stores (issue #4733), or
    /// <see langword="null"/> when it stores none. A decided sub-saga recorded
    /// before sequencing counts as <c>0</c>; an undecided one is skipped, since
    /// it is sequenced only after the counter a caller reads first. Pure read.
    /// </summary>
    [AlwaysInterleave]
    Task<long?> GetCrossTreeSequenceFloorAsync();

    /// <summary>
    /// Receiver-side analogue of
    /// <see cref="RegisterExternalDecisionAuthorityAsync"/>: registers that the
    /// replicated cross-tree sub-saga identified by <paramref name="txid"/>
    /// delegates its commit/abort visibility on <i>this receiver cluster</i> to
    /// the receiver coordinator grain keyed by
    /// <paramref name="receiverCoordinatorKey"/> (a compound origin-cluster +
    /// operation-id key). Called when a cross-tree terminal's per-shard arrival
    /// gate completes on the receiver, strictly <i>before</i> the receiver
    /// notifies that coordinator, so no reader observes one participating tree
    /// committed while a sibling tree is still pre-barrier. While the delegation
    /// is active and no local terminal decision has been recorded, status
    /// queries for <paramref name="txid"/> resolve against the receiver
    /// coordinator's single global decision (caching the verdict locally once
    /// terminal), so every replicated participating tree flips visible at the
    /// instant the receiver coordinator's wait set completes. Idempotent: a
    /// repeat with the same <paramref name="receiverCoordinatorKey"/> is a
    /// no-op; a repeat after the local decision was already recorded is ignored.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The txid is already delegated through
    /// <see cref="RegisterExternalDecisionAuthorityAsync"/>; see that member for
    /// why the two maps must stay disjoint. Nothing is mutated when this throws.
    /// </exception>
    [AlwaysInterleave]
    Task RegisterReceiverDecisionAuthorityAsync(Guid txid, string receiverCoordinatorKey);

    /// <summary>
    /// Observes this tree's cross-tree atomic-write delegation state for the
    /// cross-tree-consistent backup fence. Resolves every active delegation
    /// against its coordinator first (caching any newly-terminal verdict and
    /// dropping the delegation), then reports how many cross-tree sagas remain
    /// genuinely in-flight together with the monotonic
    /// <see cref="State.TxRegistryState.CrossTreeRegistrationEpoch"/>. The fence
    /// drains until <see cref="CrossTreeInFlightObservation.InFlightCount"/> is
    /// zero, then re-observes after capturing to confirm the epoch did not move
    /// (no cross-tree saga registered during the capture window). Safe to
    /// interleave with reads.
    /// </summary>
    /// <returns>The current in-flight cross-tree saga count and registration epoch.</returns>
    Task<CrossTreeInFlightObservation> ObserveCrossTreeInFlightAsync();

    /// <summary>
    /// Returns the recorded outcome for <paramref name="txid"/>. Returns
    /// <see cref="TxStatus.InFlight"/> when no decision has ever been recorded
    /// (the saga is still preparing, or was dropped outright by
    /// <see cref="ForgetAsync"/> with no tombstone left behind), and
    /// <see cref="TxStatus.Indeterminate"/> when a decision <i>is</i> recorded
    /// but is no longer reportable - because its tombstone has outlived
    /// <see cref="LatticeOptions.TxDecisionRetention"/>, or because the saga is
    /// delegated to a coordinator this registry could not reach.
    /// <para>
    /// The two are deliberately not collapsed. <see cref="TxStatus.InFlight"/>
    /// is an affirmative claim that the saga has not decided, and the visibility
    /// gate acts on it by serving each prepared key's pre-saga value; returning
    /// it for a saga that may well have committed turns a retention boundary or
    /// a single unreachable grain into a silent disclosure of superseded data.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<TxStatus> GetStatusAsync(Guid txid);

    /// <summary>
    /// Batched form of <see cref="GetStatusAsync"/>. Returns a map from
    /// every requested <paramref name="txids"/> to its current status
    /// (<see cref="TxStatus.InFlight"/> for unknown ids, and
    /// <see cref="TxStatus.Indeterminate"/> for a recorded-but-aged-out one,
    /// exactly as the single-key form).
    /// </summary>
    [AlwaysInterleave]
    Task<Dictionary<Guid, TxStatus>> GetStatusManyAsync(IReadOnlyList<Guid> txids);

    /// <summary>
    /// Returns the decision physically stored for <paramref name="txid"/>,
    /// bypassing the retention mask that <see cref="GetStatusAsync"/> applies:
    /// a decision whose tombstone has aged out is returned as the terminal
    /// verdict it actually is, and only a txid with no stored row at all comes
    /// back as <see cref="TxStatus.InFlight"/>.
    /// <para>
    /// <b>This is not a general-purpose read.</b> It exists for the leaf's
    /// self-terminalisation sweep, which is trying to finish a prepare it is
    /// still holding, and for which the honest answer to "did this commit?" is
    /// the recorded one. Answering a <i>reader</i> from this method would make
    /// the value a client observes depend on when the prune pass happened to
    /// run, which is precisely the non-determinism the retention mask exists to
    /// remove, so the read path must keep using <see cref="GetStatusAsync"/> and
    /// hiding the key. The distinction is between finishing work the node
    /// already owns and disclosing an outcome to a caller.
    /// </para>
    /// <para>
    /// One reader may ask: the leaf's check of a shadow marker, and it may act on
    /// <see cref="TxStatus.Aborted"/> only (issue #7114). An aborted saga reads the
    /// same before the retention ends and after the row is pruned, so that answer
    /// does not depend on when the prune pass ran.
    /// </para>
    /// <para>
    /// A mixed-version cluster whose registry activation predates this method
    /// fails the call rather than answering it. Every caller is a per-saga
    /// sweep step that already tolerates a failed step by leaving the prepare in
    /// place for the next sweep, so the degradation is a delayed terminalisation
    /// and never an incorrect one.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<TxStatus> GetRecordedStatusAsync(Guid txid);

    /// <summary>
    /// Batched form of <see cref="GetRecordedStatusAsync"/>: one read-committed
    /// observation answering every requested <paramref name="txids"/> with the
    /// decision physically stored for it (<see cref="TxStatus.InFlight"/> when
    /// none is). The same caveats apply: this is for callers transferring or
    /// finishing state the node owns, never for answering a reader. At most
    /// <see cref="MaxMaintenanceProbeBatchSize"/> ids per call.
    /// </summary>
    [AlwaysInterleave]
    Task<Dictionary<Guid, TxStatus>> GetRecordedStatusManyAsync(IReadOnlyList<Guid> txids);

    /// <summary>The maximum number of transactions in one maintenance probe.</summary>
    const int MaxMaintenanceProbeBatchSize = 128;

    /// <summary>
    /// Returns, for each requested transaction, whether it has participants but
    /// no physically recorded commit or abort. Read-committed, like
    /// <see cref="GetRecordedStatusAsync"/> and <see cref="GetParticipantsAsync"/>;
    /// does not resolve delegated decisions or apply the retention mask. For
    /// maintenance clamps, not reader visibility.
    /// </summary>
    [AlwaysInterleave]
    Task<Dictionary<Guid, bool>> HasUndecidedParticipantsManyAsync(IReadOnlyList<Guid> txids);

    /// <summary>
    /// Returns whether both participants and a physically recorded terminal are
    /// absent in one read-committed observation. For replay purge checks only.
    /// </summary>
    [AlwaysInterleave]
    Task<bool> IsPurgedAsync(Guid txid);

    /// <summary>
    /// The batches that touch one of <paramref name="shards"/> and have not ended on every shard, each with the time since
    /// this activation was first asked about it (issue #7023). A batch is named from before its first prepare until each
    /// leaf it touched has its end. One that has aborted is not: it leaves no value. <see langword="null"/> if one of them
    /// came from another cluster, for this registry never learns that such a batch has ended, or if there are too many. For maintenance only.
    /// </summary>
    [AlwaysInterleave]
    Task<Dictionary<Guid, TimeSpan>?> GetOpenBatchesAsync(IReadOnlyList<int> shards);

    /// <summary>
    /// Returns a snapshot of every recorded saga decision currently in
    /// the registry. Used by the lattice-level read fan-out path to
    /// capture a single tree-wide view of decisions before parallel
    /// per-shard scans, ensuring every leaf in the same scan applies
    /// the same registry decision view (linearizable scan over the
    /// registry's transition moment). Decisions not present in the
    /// returned map default to <see cref="TxStatus.InFlight"/> at the
    /// caller - consistent with "decision not yet recorded as of this
    /// snapshot's wall-clock moment".
    /// <para>
    /// A decision whose tombstone has outlived
    /// <see cref="LatticeOptions.TxDecisionRetention"/> is present in the map as
    /// <see cref="TxStatus.Indeterminate"/>, <b>not</b> omitted from it. That
    /// distinction is load-bearing for any consumer that treats the map as a
    /// transferable payload rather than a local read: this dictionary is what a
    /// cross-cluster snapshot export is built from, and while aged-out rows were
    /// dropped, an aged-out <see cref="TxStatus.Committed"/> saga reached the
    /// receiver as absence, was read as "still preparing", and could never be
    /// corrected - its terminal was already behind the incremental stream the
    /// receiver drains next. Callers must therefore keep the default for a
    /// genuinely absent txid at <see cref="TxStatus.InFlight"/> and must not
    /// re-collapse <see cref="TxStatus.Indeterminate"/> onto it.
    /// </para>
    /// </summary>
    Task<Dictionary<Guid, TxStatus>> SnapshotAsync();

    /// <summary>
    /// Atomically captures the registry's
    /// <see cref="SnapshotAsync"/> result together with the matching
    /// <see cref="GetDecisionsRevisionAsync"/> reading, in a single
    /// turn-serialised call. Used by reader-side double-checked
    /// retries in <c>LatticeGrain</c> to feed the cheap revision-probe
    /// stability check without the inter-call skew that a sequential
    /// <c>(SnapshotAsync, GetDecisionsRevisionAsync)</c> pair would
    /// admit (a writer's turn can interleave between the two calls,
    /// producing a snapshot whose dict reflects revision <c>N</c>
    /// alongside a probe reading <c>N+1</c>).
    /// </summary>
    Task<TxRegistrySnapshot> SnapshotWithRevisionAsync();

    /// <summary>
    /// Cheap monotonic-revision probe paired with
    /// <see cref="SnapshotAsync"/>. The returned <see cref="long"/>
    /// changes (strictly increases, by an unspecified amount) on every
    /// change to the registry's <em>readable decision surface</em>; two
    /// probe values <c>v1</c> and <c>v2</c> taken before and after an
    /// arbitrary work window with <c>v1 == v2</c> are sufficient
    /// evidence that <em>no</em> such change occurred during
    /// the window. Reader-side fast paths in <c>LatticeGrain</c>
    /// (e.g. the double-checked retry in
    /// <c>GetManyAsyncCore</c> / <c>CountAsync</c>) use this to replace
    /// the snap2 dictionary fetch of the double-checked retry with a
    /// cheap version probe: when <c>v1 == v2</c> the snap1 dictionary
    /// is provably still authoritative and the second dictionary
    /// serialization is elided.
    /// <para>
    /// The readable surface is <em>not</em> the recorded-decisions map
    /// alone. <see cref="SnapshotAsync"/> reports any decision whose
    /// tombstone has outlived <c>TxDecisionRetention</c> as
    /// <see cref="TxStatus.Indeterminate"/> rather than at its recorded
    /// outcome, so a row changes what it says purely because the clock
    /// advanced, with no mutation anywhere to hang a counter bump on. The
    /// returned value
    /// is therefore a <em>composite</em>: the persisted
    /// decisions counter, plus the number of tombstones currently past
    /// their retention boundary, plus a persisted count of tombstones
    /// already retired from that live set. The first two terms track the
    /// surface; the third exists so the sum can never fall when a batch
    /// prune moves several rows from the second term into physical
    /// removal, which would otherwise let the probe revisit a value it
    /// previously carried under a different surface. Callers must treat
    /// the value as an opaque comparison token and must not read
    /// arithmetic meaning into the size of a step.
    /// </para>
    /// <para>
    /// Multi-silo safety: every persisted term is part of the
    /// registry's grain state and is observed atomically with each
    /// decision mutation under the registry's single-turn token, and the
    /// clock-derived term is evaluated inside the same call, so a
    /// reader on any silo issuing this probe gets the same authoritative
    /// view (the probe is still a grain RPC to the single-activation
    /// registry; the saving is the elided dictionary payload, not the
    /// RPC turn itself).
    /// </para>
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so the probe
    /// never queues behind a registry state write. Since group commit
    /// (issue #3475) every mutating call interleaves too, and its in-memory
    /// mutation - the Decisions map, the tombstone map, and both counters -
    /// is applied synchronously and then held pending until a shared write
    /// carrying it is durable. The probe deliberately does <b>not</b> wait
    /// for that write, so it can report a token that already includes an
    /// un-durable mutation (it could before group commit too: the probe
    /// interleaved with a writer awaiting its own write). That is safe
    /// because the token is only an equality comparison against a token
    /// taken from a read-committed <see cref="SnapshotWithRevisionAsync"/>:
    /// a token that runs ahead of durable state can only mismatch, and a
    /// mismatch costs a conservative snapshot refetch, which itself waits
    /// for the write. If the write then fails and the mutation is rolled
    /// back, the token returns to its durable value, which the probe's
    /// consumer treats the same way. Group commit does not widen this:
    /// the terms still move synchronously with the maps, so a probe never
    /// sees a token and a map from different mutations. Aligned
    /// <see cref="long"/> reads are JIT-atomic on every supported runtime
    /// architecture and the surrounding Task continuation establishes the
    /// memory barrier needed to see the most recent write.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<long> GetDecisionsRevisionAsync();

    /// <summary>
    /// Drops the recorded outcome for <paramref name="txid"/>. Called
    /// after every touched leaf has applied its terminal so the
    /// registry's persisted footprint stays bounded. The decision is tombstoned
    /// for <see cref="LatticeOptions.TxDecisionRetention"/>: ordinary status
    /// reads keep returning the recorded decision until that window ends, then
    /// <see cref="TxStatus.Indeterminate"/> until the row is pruned (lazily, by
    /// a later forget or an admission-time reclaim), and once it is pruned the
    /// txid reads as absent (<see cref="TxStatus.InFlight"/> unless it resolves
    /// through a cross-tree delegation). With zero retention the row is removed
    /// immediately.
    /// </summary>
    [AlwaysInterleave]
    Task ForgetAsync(Guid txid);

    /// <summary>
    /// Idempotently records that the shard identified by
    /// <paramref name="shardIndex"/> routed at least one prepare-phase
    /// write under the saga identified by <paramref name="txid"/>.
    /// Repeated calls with the same <paramref name="txid"/> /
    /// <paramref name="shardIndex"/> pair are no-ops and do not
    /// trigger a state write.
    /// <para>
    /// Each <c>ShardRootGrain</c> calls this exactly once per saga it
    /// participates in (gated by a per-activation dedup set), so a
    /// saga touching <i>N</i> shards produces at most <i>N</i>
    /// registry writes regardless of how many keys it prepared per
    /// shard. The participant set is queried at terminal-broadcast
    /// time by <see cref="GetParticipantsAsync"/> so the fan-out
    /// reaches every shard that holds a pending bucket, even when
    /// routing flips between the prepare and broadcast windows
    /// (e.g. an in-flight shard split landing mid-saga).
    /// </para>
    /// <para>
    /// Cleared by <see cref="ForgetAsync"/> alongside the decision
    /// entry so the persisted footprint stays bounded by in-flight +
    /// recently-completed sagas.
    /// </para>
    /// <para>
    /// A forwarded prepare's registration (one carrying the forwarded-prepare
    /// marker for this registry's tree, for a saga this cluster authored) joins
    /// an existing row but never creates one (issue #4632): the saga's
    /// coordinator holds the row from before its first prepare until
    /// <see cref="ForgetAsync"/>, so an absent row means the saga was forgotten,
    /// and a late forward must not make it read as live again.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task RegisterParticipantAsync(Guid txid, int shardIndex);

    /// <summary>
    /// Bulk-register variant of <see cref="RegisterParticipantAsync"/>:
    /// inserts every distinct entry of <paramref name="shardIndices"/>
    /// into the saga's participant set under a single
    /// <c>WriteStateAsync</c> turn. Per-shard
    /// <see cref="RegisterParticipantAsync"/> calls that arrive
    /// subsequently observe their slot already populated and
    /// short-circuit without writing state.
    /// <para>
    /// Used by the saga coordinator to pre-register the touched-shard
    /// set captured at <c>PrepareAsync</c> time, collapsing what would
    /// otherwise be N per-shard registration RPCs (each with its own
    /// <c>WriteStateAsync</c> against the per-tree registry, which is
    /// non-reentrant and forces them to serialise) into one bulk
    /// write. The per-shard <see cref="RegisterParticipantAsync"/>
    /// path remains the authoritative drift-correction primitive: it
    /// still runs from each <c>ShardRootGrain.RecordAffectedLeafIfPreparedAsync</c>
    /// call and covers the case where a key's prepare lands on a
    /// shard outside the saga's pre-registered set (e.g. an in-flight
    /// shard split arriving between Prepare and Execute).
    /// </para>
    /// <para>
    /// Idempotent: a duplicate bulk call (e.g. on saga reminder
    /// replay) is a no-op when every requested index is already
    /// present in the participant set. The implementation only writes
    /// state when at least one index was newly added; an empty or
    /// fully-redundant <paramref name="shardIndices"/> list is a free
    /// in-memory check.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task RegisterParticipantsAsync(Guid txid, IReadOnlyList<int> shardIndices);

    /// <summary>
    /// Admission gate for a <b>new</b> atomic-write saga, called by the saga
    /// before it persists its execute phase or touches any shard. Completes
    /// when the registry's estimated persisted row size is below
    /// <see cref="LatticeOptions.TxRegistryAdmissionBudgetBytes"/> (or the
    /// bound is disabled), and otherwise throws
    /// <see cref="LatticeSaturatedException"/> with
    /// <see cref="LatticeSaturationSource.TxRegistryCapacity"/>.
    /// <para>
    /// The estimate is a count-weighted sum over the registry's maps (O(1) in
    /// the tombstone count; it walks only the open snapshot pins), never a
    /// re-serialisation, so the healthy path is a synchronous answer
    /// with no state write. Over the budget, the gate first reclaims any
    /// tombstones that have aged out of
    /// <see cref="LatticeOptions.TxDecisionRetention"/> (one group-committed
    /// write, the same prune <see cref="ForgetAsync"/> runs inline) and only
    /// refuses if the row is still over budget after that. This is what lets
    /// admission resume on an idle tree that has no in-flight saga left to
    /// call <see cref="ForgetAsync"/>.
    /// </para>
    /// <para>
    /// Interleaves, because a gate that queued behind in-flight writes would
    /// re-introduce the serialisation group commit removes. It reads the
    /// in-memory maps including mutations not yet durable; that only ever
    /// over-counts relative to the durable row, which is the safe direction
    /// for an admission bound, and no decision is disclosed. The gate is a
    /// probe rather than a reservation, so concurrent sagas that pass it
    /// together may overshoot the budget by their own entries; the headroom
    /// between the default budget and the storage limit absorbs that.
    /// Refs issue #3501, which tracks lifting the ceiling itself.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task EnsureSagaAdmissionAsync();

    /// <summary>
    /// Returns the sorted set of physical shard indices that have
    /// registered as participants in the saga identified by
    /// <paramref name="txid"/>. Returns an empty list when no
    /// participant has registered (the saga touched no shards on this
    /// tree, or its participants have already been forgotten via
    /// <see cref="ForgetAsync"/>). The result is sorted ascending so
    /// callers can use it as a deterministic broadcast target list.
    /// </summary>
    [AlwaysInterleave]
    Task<IReadOnlyList<int>> GetParticipantsAsync(Guid txid);

    /// <summary>
    /// Records the arrival of a single cross-cluster terminal record
    /// for the saga identified by <paramref name="txid"/>. Used by the
    /// receiver-side replication apply path
    /// (<see cref="Orleans.Lattice.BPlusTree.IReplicationApplyGrain.ApplyTxTerminalAsync"/>) to
    /// gate the per-tree linearization mark until every per-source-shard
    /// terminal of the saga has been observed, so a reader concurrent
    /// with cross-cluster replication of a multi-shard
    /// <c>SetManyAtomicAsync</c> never observes a strict subset of the
    /// saga's keys at the new value.
    /// <para>
    /// Idempotent on duplicate-delivery retries: a repeat call with the
    /// same <paramref name="sourceShardIndex"/> is a no-op and does not
    /// double-count the arrival. Adopts
    /// <c>max(seen, expectedShardCount)</c> for the saga's expected
    /// total so a producer-side mid-saga shadow-forward split that
    /// grows the touched-shard set between successive per-shard
    /// terminals never under-counts. The same gate applies to commit
    /// and abort terminals - a saga's outcome is either committed by
    /// every per-source-shard terminal or aborted by every
    /// per-source-shard terminal; a mixed-outcome arrival sequence
    /// throws <see cref="InvalidOperationException"/> via the same
    /// invariant that protects <see cref="MarkCommittedAsync"/> /
    /// <see cref="MarkAbortedAsync"/>.
    /// </para>
    /// <para>
    /// When <paramref name="expectedShardCount"/> is <c>0</c> (a legacy
    /// producer that pre-dates this gate), the call short-circuits to
    /// the legacy "mark on first terminal" semantic by reporting the
    /// arrival as <see cref="TerminalTallyResult.IsFinal"/> immediately
    /// - preserving today's best-effort cross-cluster atomic-visibility
    /// contract during rolling upgrades.
    /// </para>
    /// </summary>
    /// <param name="txid">Source saga's transaction id.</param>
    /// <param name="sourceShardIndex">
    /// The authoring-cluster's shard index from which this terminal was
    /// shipped. Used as the dedup key for the tally - the receiver's
    /// own shard layout is irrelevant.
    /// </param>
    /// <param name="committed">
    /// <c>true</c> for commit terminals, <c>false</c> for abort
    /// terminals.
    /// </param>
    /// <param name="expectedShardCount">
    /// The producer-stamped <c>AtomicShardCount</c> on the incoming
    /// terminal record. <c>0</c> means the producer did not stamp a
    /// gate (legacy peer); a positive value names the total number of
    /// distinct source-shard terminals the saga shipped.
    /// </param>
    [AlwaysInterleave]
    Task<TerminalTallyResult> RecordTerminalArrivalAsync(
        Guid txid,
        int sourceShardIndex,
        bool committed,
        int expectedShardCount);

    /// <summary>
    /// Installs a snapshot pin against the registry. Every txid in
    /// <paramref name="txids"/> is held back from tombstone-prune
    /// physical removal for the lifetime of the pin (the union of every
    /// unexpired pin's txid set is the "do not prune" predicate
    /// consulted by <c>PruneExpired</c>). The pin's
    /// <see cref="State.SnapshotPin.ExpiresAt"/> is set to
    /// <c>now + ttl</c>; a cursor refreshes its pin on every step via
    /// <see cref="RefreshPinAsync"/>, and a pin past <c>ExpiresAt</c> is
    /// evicted by the next prune pass regardless of subsequent
    /// <see cref="RefreshPinAsync"/> attempts.
    /// <para>
    /// Throws <see cref="LatticeCursorRegistryPinExhaustedException"/>
    /// when accepting the pin would push the registry-wide union of
    /// pinned txids over
    /// <see cref="LatticeOptions.MaxPinnedSagaDecisions"/>. The new pin
    /// is not recorded; existing pins are untouched.
    /// </para>
    /// <para>
    /// Idempotent on repeated calls with the same <paramref name="pinId"/>:
    /// the second call replaces the prior pin's txid set and expiry
    /// timestamp wholesale, which matches the cursor-open code path
    /// (a single cursor only ever installs one pin under one pinId).
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task PinSnapshotAsync(Guid pinId, IReadOnlyCollection<Guid> txids, TimeSpan ttl);

    /// <summary>
    /// Slides the <see cref="State.SnapshotPin.ExpiresAt"/> on the pin
    /// identified by <paramref name="pinId"/> to <c>now + ttl</c>.
    /// Returns <c>true</c> when the pin was found and refreshed;
    /// returns <c>false</c> when the pin has already been evicted
    /// (either by an explicit <see cref="UnpinSnapshotAsync"/> or by
    /// expiry past its prior <c>ExpiresAt</c>). The cursor grain
    /// surfaces a <c>false</c> result as
    /// <see cref="LatticeCursorSnapshotExpiredException"/> on its next
    /// step.
    /// </summary>
    [AlwaysInterleave]
    Task<bool> RefreshPinAsync(Guid pinId, TimeSpan ttl);

    /// <summary>
    /// Removes the pin identified by <paramref name="pinId"/>. A
    /// missing pinId is a safe no-op (the pin may have been expired by
    /// the prune pass before the cursor's close call arrived).
    /// </summary>
    [AlwaysInterleave]
    Task UnpinSnapshotAsync(Guid pinId);

    /// <summary>
    /// Returns the registry-wide union of pinned saga txids - the size
    /// of the set the prune pass holds back from physical removal.
    /// Exposed for diagnostics and observability (the
    /// <c>orleans.lattice.registry.snapshot.pin_count</c> gauge reads
    /// this).
    /// </summary>
    [AlwaysInterleave]
    Task<int> GetPinnedDecisionCountAsync();

    /// <summary>
    /// Acquires (or upgrades) a snapshot capture's hold on this registry under
    /// <paramref name="token"/> for <paramref name="lease"/> (issue #4485).
    /// Several captures may hold the registry at once; the strongest live hold
    /// decides what is refused. Writes and prepares are never refused.
    /// <list type="bullet">
    /// <item><description>
    /// <see cref="TxRegistryCaptureGateMode.Fence"/> refuses every NEW cross-tree
    /// delegation registration (<see cref="RegisterExternalDecisionAuthorityAsync"/>
    /// and <see cref="RegisterReceiverDecisionAuthorityAsync"/>) with
    /// <see cref="TxDecisionGateRefusedException"/>.
    /// </description></item>
    /// <item><description>
    /// <see cref="TxRegistryCaptureGateMode.Gate"/> additionally refuses every
    /// <see cref="MarkCommittedAsync"/> / <see cref="MarkAbortedAsync"/> that
    /// would record a new decision (a repeat of an existing decision is
    /// admitted), never caches a delegated coordinator verdict, and answers
    /// <see cref="GetStatusForTerminalAsync"/> from local decisions only. On
    /// acquisition it snapshots its local decisions (read-committed, with
    /// expired tombstones reported as <see cref="TxStatus.Indeterminate"/> and
    /// no coordinator dialled): the capture's D0, served by
    /// <see cref="GetCaptureGateStatusManyAsync"/>.
    /// </description></item>
    /// </list>
    /// A hold that is neither renewed nor released lapses at the end of its
    /// lease, so a crashed capture cannot wedge sagas. The hold is kept in
    /// memory only: a registry reactivation drops it, which
    /// <see cref="ReleaseCaptureGateAsync"/> then reports so the capture fails
    /// closed.
    /// </summary>
    /// <param name="token">The capture's gate token.</param>
    /// <param name="mode">The strength of the hold.</param>
    /// <param name="lease">How long the hold lasts unless renewed.</param>
    /// <returns>A task that completes once the hold is in force (and, for a gate, once D0 is captured).</returns>
    [AlwaysInterleave]
    Task AcquireCaptureGateAsync(Guid token, TxRegistryCaptureGateMode mode, TimeSpan lease);

    /// <summary>
    /// Acquires a nonrenewable decision gate for a multi-key read. Read gates
    /// never overlap on this registry, and release or expiry is followed by a
    /// writer-open admission window before the next read gate. Acquisition is
    /// bounded by <paramref name="lease"/> and observes cancellation.
    /// Existing snapshot-capture admission is unchanged.
    /// </summary>
    /// <param name="token">The read's gate token.</param>
    /// <param name="lease">The acquisition budget and hold lifetime.</param>
    /// <param name="cancellationToken">Cancels acquisition.</param>
    /// <returns>A task that completes with D0 captured under the hold.</returns>
    [AlwaysInterleave]
    Task AcquireReadCaptureGateAsync(Guid token, TimeSpan lease, CancellationToken cancellationToken = default);

    /// <summary>
    /// Extends the hold under <paramref name="token"/> to <c>now + lease</c>.
    /// Returns <see langword="false"/> when the hold is not live (never
    /// acquired, released, lapsed, or lost to a reactivation), or is a
    /// nonrenewable read hold; a lapsed hold is never revived.
    /// </summary>
    /// <param name="token">The capture's gate token.</param>
    /// <param name="lease">The new lease, measured from now.</param>
    /// <returns>Whether the hold was live and is now extended.</returns>
    [AlwaysInterleave]
    Task<bool> RenewCaptureGateAsync(Guid token, TimeSpan lease);

    /// <summary>
    /// Releases the hold under <paramref name="token"/>. Returns
    /// <see langword="true"/> only when the hold was live, without a lapse, from
    /// its acquisition until this call; the capture accepts its cut only when
    /// every registry it held returns <see langword="true"/>.
    /// </summary>
    /// <param name="token">The capture's gate token.</param>
    /// <returns>Whether the hold was continuously live.</returns>
    [AlwaysInterleave]
    Task<bool> ReleaseCaptureGateAsync(Guid token);

    /// <summary>
    /// Resolves <paramref name="txids"/> against the decision snapshot (D0) the
    /// gate under <paramref name="token"/> captured. A txid absent from D0 is
    /// <see cref="TxStatus.InFlight"/>. Throws
    /// <see cref="TxDecisionGateRefusedException"/> with
    /// <see cref="TxDecisionGateRefusal.GateLapsed"/> when the gate is not live,
    /// so a capture never resolves against a lapsed gate.
    /// </summary>
    /// <param name="token">The capture's gate token.</param>
    /// <param name="txids">The transaction ids to resolve.</param>
    /// <returns>The per-txid status as of D0.</returns>
    [AlwaysInterleave]
    Task<Dictionary<Guid, TxStatus>> GetCaptureGateStatusManyAsync(Guid token, IReadOnlyList<Guid> txids);

    /// <summary>
    /// Returns a defensive copy of the local decision snapshot (D0) captured by
    /// the live gate under <paramref name="token"/>. Unlike a reader snapshot,
    /// this preserves recorded expired decisions and never resolves delegated
    /// coordinators. An absent transaction resolves as InFlight.
    /// Throws <see cref="TxDecisionGateRefusedException"/> when the gate is lost.
    /// </summary>
    /// <param name="token">The capture's gate token.</param>
    /// <returns>The local decisions captured at gate acquisition.</returns>
    [AlwaysInterleave]
    Task<Dictionary<Guid, TxStatus>> GetCaptureGateSnapshotAsync(Guid token);

    /// <summary>
    /// The transactions the capture under <paramref name="token"/> resolved through
    /// <see cref="GetCaptureGateStatusManyAsync"/> as <see cref="TxStatus.InFlight"/>:
    /// the sagas pending in the capture that it held pre-saga. An incremental backup
    /// layered on the capture needs them, because such a saga can be decided later
    /// with none of its records inside the increment's delta window (issue #4589).
    /// Throws <see cref="TxDecisionGateRefusedException"/> with
    /// <see cref="TxDecisionGateRefusal.GateLapsed"/> when the gate is not live.
    /// </summary>
    /// <param name="token">The capture's gate token.</param>
    /// <returns>The transactions resolved as undecided under the gate.</returns>
    [AlwaysInterleave]
    Task<IReadOnlyList<Guid>> GetCaptureGateUndecidedAsync(Guid token);

    /// <summary>
    /// The status read for a caller about to APPLY a terminal on the strength of
    /// the answer: the leaf self-terminalise sweep and the shard split's
    /// retroactive sweep (issue #4485). A terminal verdict is returned only when
    /// it is durably recorded on this registry, so every terminal applied
    /// anywhere follows a local decision. A delegated txid is resolved against
    /// its coordinator and the verdict returned only once it is durably cached;
    /// while a capture holds the gate no verdict is cached, so such a txid reads
    /// <see cref="TxStatus.InFlight"/>.
    /// </summary>
    /// <param name="txid">The transaction id.</param>
    /// <returns>The recorded status.</returns>
    [AlwaysInterleave]
    Task<TxStatus> GetStatusForTerminalAsync(Guid txid);

    /// <summary>
    /// Batched <see cref="GetStatusForTerminalAsync"/>.
    /// </summary>
    /// <param name="txids">The transaction ids.</param>
    /// <returns>The per-txid recorded status.</returns>
    [AlwaysInterleave]
    Task<Dictionary<Guid, TxStatus>> GetStatusManyForTerminalAsync(IReadOnlyList<Guid> txids);

    /// <summary>
    /// Terminal-intent status followed, only for an Indeterminate answer,
    /// by the local recorded verdict. For settlement callers, not reader visibility.
    /// Preserves both reads' durability waits and the capture decision gate.
    /// </summary>
    [AlwaysInterleave]
    Task<TxStatus> GetStatusForSettlementAsync(Guid txid);

    /// <summary>
    /// Reader-intent status followed, only for an Indeterminate answer,
    /// by the local recorded verdict. Used to deduplicate a forwarded prepare, never
    /// to apply a terminal or answer a value read.
    /// </summary>
    [AlwaysInterleave]
    Task<TxStatus> GetStatusForPrepareDedupAsync(Guid txid);

    /// <summary>
    /// Batched settlement with a conditional local recorded-verdict fallback.
    /// Retains the terminal batch's durability and capture gates. For migration
    /// cleanup, not reader visibility.
    /// </summary>
    [AlwaysInterleave]
    Task<Dictionary<Guid, TxStatus>> GetStatusManyForSettlementAsync(IReadOnlyList<Guid> txids);

    /// <summary>
    /// Checks the prepare-dedup status first, then participants only if undecided.
    /// An absent participant row proves forgetting only for a locally authored
    /// forwarded prepare; callers must not use this for peer-origin prepares.
    /// </summary>
    [AlwaysInterleave]
    Task<bool> IsDecidedOrForgottenForPrepareAsync(Guid txid);
}

/// <summary>
/// Outcome of a single
/// <see cref="Orleans.Lattice.BPlusTree.ITxRegistryGrain.RecordTerminalArrivalAsync(Guid, int, bool, int)"/>
/// call: did this arrival complete the saga's per-source-shard tally,
/// and (when it did) what outcome should the receiver flip the per-tree
/// linearization mark to. Pure value type - the registry has already
/// persisted the tally state by the time this returns, so a crash
/// between the registry update and the caller's subsequent fan-out is
/// safe (the tally remains gated; a re-delivery of any terminal will
/// re-evaluate and re-issue the flip).
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.TerminalTallyResult)]
[Immutable]
internal readonly record struct TerminalTallyResult
{
    /// <summary>
    /// <c>true</c> when this arrival was the final per-source-shard
    /// terminal of the saga (i.e. the tallied distinct source-shard
    /// count met or exceeded the producer-stamped
    /// <c>AtomicShardCount</c>), <i>or</i> when the producer did not
    /// stamp a gate (<c>expectedShardCount == 0</c>, legacy producer)
    /// so the gate falls back to "mark on first terminal" semantics.
    /// The receiver's <c>ApplyTxTerminalAsync</c> consults this flag
    /// to decide whether to flip the per-tree linearization mark to
    /// <see cref="FinalOutcome"/>; when <c>false</c>, the receiver
    /// records the arrival but does not flip the mark, leaving the
    /// saga's pending bucket invisible to readers until the remaining
    /// per-shard terminals arrive.
    /// </summary>
    [Id(0)] public bool IsFinal { get; init; }

    /// <summary>
    /// The saga outcome stamped on the most recent arrival, or
    /// <see cref="TxStatus.InFlight"/> when no arrival has been
    /// recorded. Meaningful only when <see cref="IsFinal"/> is
    /// <c>true</c> - the caller flips
    /// <see cref="Orleans.Lattice.BPlusTree.ITxRegistryGrain.MarkCommittedAsync(Guid)"/> /
    /// <see cref="Orleans.Lattice.BPlusTree.ITxRegistryGrain.MarkAbortedAsync(Guid)"/> from this
    /// value.
    /// </summary>
    [Id(1)] public TxStatus FinalOutcome { get; init; }

    /// <summary>
    /// The full set of source-shard indices observed for this saga so
    /// far, including the current arrival. Sorted ascending so the
    /// caller can use the result deterministically. Populated only when
    /// <see cref="IsFinal"/> is <c>true</c>; an in-progress tally
    /// returns an empty list to avoid shipping interim state that the
    /// caller will not act on. When the legacy fast path fires
    /// (<c>expectedShardCount == 0</c>), the list contains only the
    /// current arrival's <c>sourceShardIndex</c> - matching the
    /// pre-gate one-terminal-per-arrival fan-out semantic.
    /// <para>
    /// Receivers use this list to drive the per-shard terminal fan-out:
    /// the per-leaf pending-bucket flip MUST be deferred until every
    /// per-source-shard terminal has arrived, because once a leaf
    /// drains its pending bucket the bucket is no longer there for
    /// <c>ResolvePendingStatusAsync</c> to dial back through the
    /// registry. Gating the fan-out on <see cref="IsFinal"/> means a
    /// reader concurrent with the saga's replication observes either
    /// the pre-saga value (registry says InFlight, leaf still has a
    /// pending bucket) or every key at the post-saga value (registry
    /// flipped, leaves drained) - never a split view.
    /// </para>
    /// </summary>
    [Id(2)] public IReadOnlyList<int> ObservedSourceShards { get; init; }
}

/// <summary>
/// Outcome of an atomic-write saga, as recorded by
/// <see cref="ITxRegistryGrain"/>.
/// <para>
/// The four cases split along two independent axes, and conflating them is the
/// defect this type was widened to remove. <see cref="Committed"/> and
/// <see cref="Aborted"/> are <i>decided</i>. <see cref="InFlight"/> is
/// <i>undecided</i> - a positive claim that no decision exists as of the read's
/// moment. <see cref="Indeterminate"/> is neither: it is a refusal to answer,
/// asserting only that the registry cannot currently establish which of the
/// other three holds. A consumer that treats <c>Indeterminate</c> as
/// <c>InFlight</c> is asserting "not committed" on the registry's behalf when
/// the registry said no such thing, which is exactly how a committed write comes
/// to be served at its pre-saga value.
/// </para>
/// </summary>
/// <remarks>
/// <b>Wire compatibility.</b> The cases are additive by value, so a node running
/// an older build that receives <see cref="Indeterminate"/> deserializes an enum
/// value it has no name for. Every consumer in this repository tests for
/// <see cref="Committed"/> (or for <see cref="Committed"/> / <see cref="Aborted"/>
/// explicitly) rather than switching exhaustively, so an unknown value takes the
/// same conservative branch <see cref="InFlight"/> takes - which is precisely the
/// pre-widening behaviour. A rolling upgrade therefore degrades to today's
/// semantics on the old nodes and gains the corrected semantics on the new ones,
/// with no mixed-version case that is worse than the status quo.
/// </remarks>
[GenerateSerializer]
[Alias(TypeAliases.TxStatus)]
internal enum TxStatus
{
    /// <summary>
    /// No commit/abort decision exists for this saga as of the read's moment:
    /// the saga is still preparing (no <c>MarkCommittedAsync</c> /
    /// <c>MarkAbortedAsync</c> has been issued yet), or no such txid was ever
    /// registered on this tree.
    /// <para>
    /// This is a positive claim of absence, and it is only sound when the
    /// registry actually established it. The aged-out-decision case - a decision
    /// forgotten by
    /// <see cref="Orleans.Lattice.BPlusTree.ITxRegistryGrain.ForgetAsync(Guid)"/>
    /// long enough ago that the tombstone TTL
    /// (<see cref="LatticeOptions.TxDecisionRetention"/>) has elapsed while the
    /// row is still physically stored - is <b>not</b> reported here. It reports
    /// as <see cref="Indeterminate"/>, because the registry is masking a
    /// decision it still holds rather than establishing that none exists. A
    /// decision forgotten <i>within</i> the retention window remains queryable as
    /// <see cref="Committed"/> / <see cref="Aborted"/> so concurrent shard-split
    /// sweeps can resolve orphan pending buckets they install on destination
    /// shards after the saga's terminal fan-out.
    /// </para>
    /// </summary>
    InFlight = 0,

    /// <summary>
    /// The saga committed. Any leaf that has the saga in its pending
    /// bucket should surface the prepared (post-saga) value to readers.
    /// </summary>
    Committed = 1,

    /// <summary>
    /// The saga aborted. Any leaf that has the saga in its pending
    /// bucket should surface the pre-saga value to readers.
    /// </summary>
    Aborted = 2,

    /// <summary>
    /// The saga's outcome is <b>not currently determinable</b> by this registry.
    /// A decision may exist - it may even be recorded in this registry's own
    /// state - but the registry cannot establish it at this moment, so it
    /// declines to answer rather than guessing.
    /// <para>
    /// Produced by exactly three conditions, each of which previously reported as
    /// <see cref="InFlight"/> and so claimed "no decision exists" on evidence
    /// that established nothing of the kind:
    /// </para>
    /// <list type="number">
    ///   <item>
    ///     An <b>aged-out decision tombstone</b>. The retention window elapsed so
    ///     the read masks the row, but the row itself is still stored and still
    ///     says what it always said. The mask is a visibility policy, not a
    ///     finding of absence.
    ///   </item>
    ///   <item>
    ///     A <b>cross-tree coordinator that could not be reached</b>. The
    ///     coordinator holds the single global verdict; a failed dial establishes
    ///     nothing about what that verdict is. Reporting the fault as
    ///     "still preparing" makes a routine rolling restart look like healthy
    ///     pipelining while readers flap.
    ///   </item>
    ///   <item>
    ///     A <b>leaf that cannot consult its registry at all</b> - no tree id
    ///     stamped yet, so there is nothing to ask.
    ///   </item>
    /// </list>
    /// <para>
    /// <b>How readers must treat it.</b> As <i>hidden</i>, never as fall-through
    /// to the pre-saga value. See
    /// <see cref="Orleans.Lattice.BPlusTree.AtomicVisibilityGate.ResolveKey"/>:
    /// falling through asserts the saga did not commit, and if it did, the reader
    /// is served a stale value for a write that was acknowledged. Hiding the key
    /// asserts nothing, and resolves to the correct value the moment the outcome
    /// becomes determinable again.
    /// </para>
    /// <para>
    /// <b>How writers and sweeps must treat it.</b> As "do not act": it
    /// authorises neither draining a prepared bucket nor discarding one. A sweep
    /// that needs to resolve a prepare whose decision has aged out must ask for
    /// the recorded row explicitly through
    /// <see cref="ITxRegistryGrain.GetRecordedStatusAsync"/>,
    /// which is a deliberate, narrowly-scoped bypass of the retention mask and
    /// not something a read path may do.
    /// </para>
    /// </summary>
    Indeterminate = 3,
}
