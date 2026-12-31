namespace Orleans.Lattice;

/// <summary>
/// Shared constants for the Lattice event-stream subsystem.
/// </summary>
public static class LatticeEventConstants
{
    /// <summary>
    /// Orleans stream namespace for every <see cref="LatticeTreeEvent"/>. Stream
    /// id within this namespace is the logical tree id, so one stream exists
    /// per tree.
    /// </summary>
    public const string StreamNamespace = "orleans.lattice.events";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to propagate a saga's
    /// <c>operationId</c> through each per-key write it makes. Internal -
    /// consumers should read <see cref="LatticeTreeEvent.OperationId"/> instead.
    /// </summary>
    internal const string OperationIdRequestContextKey = "ol.opid";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the origin cluster
    /// identifier from an inbound replication / forwarding handler down
    /// into <see cref="BPlusTree.Grains.BPlusLeafGrain"/>'s write methods
    /// so the committed <c>LwwValue</c> / <c>LatticeMutation</c> can
    /// record where the mutation was authored. Public callers set this
    /// through <see cref="LatticeOriginContext"/>; they should never
    /// touch this key directly.
    /// </summary>
    internal const string OriginClusterIdRequestContextKey = "ol.ocid";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the vector-clock
    /// frontier from an inbound replication / forwarding handler down
    /// into <see cref="BPlusTree.Grains.BPlusLeafGrain"/>'s write methods
    /// so the committed <c>LwwValue</c> records the frontier observed at
    /// commit time. Public callers set this through
    /// <see cref="LatticeVectorClockContext"/>; they should never touch
    /// this key directly.
    /// </summary>
    internal const string VectorClockRequestContextKey = "ol.vc";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the per-transaction
    /// identifier (a <see cref="System.Guid"/>) from the public
    /// <see cref="ILattice"/> entry-point - or, in the saga case, the
    /// <see cref="BPlusTree.Grains.AtomicWriteGrain"/> coordinator - down
    /// into <see cref="BPlusTree.Grains.BPlusLeafGrain"/> /
    /// <see cref="BPlusTree.Grains.ShardRootGrain"/> mutation publish
    /// helpers. Stamped onto every emitted
    /// <see cref="LatticeMutation.TransactionId"/> so replication-aware
    /// observers can capture per-transaction state once and apply it to
    /// every emit in the batch. Internal - consumers should read
    /// <see cref="LatticeMutation.TransactionId"/> instead.
    /// </summary>
    internal const string TransactionIdRequestContextKey = "ol.txid";

    /// <summary>
    /// (#3348) Orleans <c>RequestContext</c> key carrying the UTC tick count at
    /// which the current top-level logical call began, stamped once by
    /// <see cref="LatticeTransactionContext.EnsureCurrent"/> and inherited
    /// unchanged by every nested grain call.
    /// <para>
    /// It exists so the WAL admission gate can bound its cumulative wait per
    /// <em>call</em> rather than per <em>append</em>. The call path holds three
    /// nested retry layers, each of which could previously open a fresh
    /// <see cref="LatticeOptions.WalAdmissionSaturationWaitBudget"/> wait, so a
    /// 5 s budget multiplied into a 90 s branch. Carrying the call's start
    /// instant lets the gate compute the remaining share of
    /// <see cref="LatticeOptions.WalAdmissionSaturationCallBudget"/> instead.
    /// </para>
    /// <para>
    /// Stored as <see cref="System.DateTimeOffset.UtcTicks"/> rather than a
    /// <see cref="System.Diagnostics.Stopwatch"/> timestamp because the value
    /// crosses silos, where monotonic tick origins are not comparable. Wall
    /// clocks are, to within cluster NTP skew, which is small next to a
    /// multi-second budget - and this bounds back-pressure, so it is a
    /// heuristic, not a correctness invariant.
    /// </para>
    /// </summary>
    internal const string CallStartTicksRequestContextKey = "ol.cstart";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to flag the current logical
    /// call as a library-internal maintenance write (resize / rebalance /
    /// compaction / internal rewrite). When the key is present and set to
    /// <c>true</c> the publish helpers stamp
    /// <see cref="LatticeMutation.Category"/> as
    /// <see cref="MutationCategory.Maintenance"/>; otherwise emits default
    /// to <see cref="MutationCategory.User"/>. Internal - set through
    /// <see cref="LatticeMaintenanceContext"/>.
    /// </summary>
    internal const string MaintenanceRequestContextKey = "ol.maint";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to mark the current logical call
    /// as <em>bulk</em> for WAL replay admission: work whose cost scales with
    /// the corpus rather than with one user request, and which may therefore be
    /// refused a place in the replay-permit queue at a lower depth than an
    /// interactive read. Absent means interactive, which is the safe default -
    /// a caller that never opts in is never de-prioritised. Set through
    /// <see cref="LatticeReplayAdmissionContext"/>.
    /// </summary>
    internal const string ReplayAdmissionBulkRequestContextKey = "ol.replayadm.bulk";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the
    /// <em>author's delta</em> - the pre-merge mutation the caller actually
    /// authored, encoded as a <c>(Kind, Payload)</c> opaque-bytes pair -
    /// from a public <see cref="ILattice"/> entry-point or a CRDT
    /// accessor down into the leaf / shard mutation publish helpers, so
    /// the emitted <see cref="LatticeMutation"/> records the producer's
    /// intent rather than only the post-merge <c>LwwValue</c> bytes. The
    /// opaque-bytes carry deliberately keeps the public extensibility
    /// contract independent of any replication-side typed delta DTO.
    /// Internal - set through <see cref="LatticeDeltaContext"/>.
    /// </summary>
    internal const string DeltaRequestContextKey = "ol.delta";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to flag the current logical
    /// call as being driven by the commit-log adapter rather than by a
    /// foreground caller. Set by the core library's WAL-first commit path
    /// on <see cref="BPlusTree.Grains.BPlusLeafGrain"/> around the
    /// post-commit observer publish so a downstream replication-aware
    /// observer can detect and short-circuit the would-be loop where its
    /// own input is fed back into the WAL.
    /// Internal - set through <see cref="LatticeCommitLogContext"/>.
    /// </summary>
    internal const string CommitLogSourceRequestContextKey = "ol.cls";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the source-cluster
    /// <see cref="Orleans.Lattice.HybridLogicalClock"/> that the leaf grain
    /// must persist verbatim on the freshly-constructed
    /// <see cref="Primitives.LwwValue{T}"/>'s timestamp slot - bypassing
    /// the standard
    /// <see cref="Orleans.Lattice.HybridLogicalClock.Tick(Orleans.Lattice.HybridLogicalClock)"/>
    /// behaviour - so receiver-side LWW resolution sees the authoring
    /// cluster's HLC bit-identically. The leaf still advances its local
    /// clock past the override via
    /// <see cref="Orleans.Lattice.HybridLogicalClock.Merge(Orleans.Lattice.HybridLogicalClock, Orleans.Lattice.HybridLogicalClock)"/>
    /// to preserve local monotonicity for any subsequent foreground
    /// tick. The supported authoring paths are the receiver-side
    /// cross-cluster atomic-visibility apply seam
    /// (<see cref="Orleans.Lattice.BPlusTree.IReplicationApplyGrain.ApplyPreparedSetAsync"/> /
    /// <see cref="Orleans.Lattice.BPlusTree.IReplicationApplyGrain.ApplyPreparedDeleteAsync"/>)
    /// and the per-entry merge apply seam
    /// (<see cref="Orleans.Lattice.BPlusTree.IReplicationApplyGrain.ApplyMergeManyAsync"/>).
    /// Internal - set through <see cref="LatticeHlcOverrideContext"/>.
    /// </summary>
    internal const string HlcOverrideRequestContextKey = "ol.hlc";

    /// <summary>
    /// <see cref="Orleans.Runtime.RequestContext"/> key marking an HLC override
    /// as a freshly minted stamp rather than a carried one (issue #4586), so the
    /// WAL clock floor still governs the write. Internal - set through
    /// <c>LatticeFreshStampContext</c>.
    /// </summary>
    internal const string FreshStampRequestContextKey = "ol.fsh";

    /// <summary>
    /// Orleans <c>RequestContext</c> key set while a receiver-bootstrap shadow
    /// copy publishes its alias. Replication preserves the bootstrap floor
    /// across this replacement because the destination contains the imported
    /// contents the floor vouches for.
    /// </summary>
    internal const string BootstrapShadowCutoverRequestContextKey = "ol.bs.cutover";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the
    /// atomic-transaction <c>(Size, Index)</c> pair from the
    /// <see cref="BPlusTree.Grains.AtomicWriteGrain"/> coordinator down
    /// into the per-key publish helpers so the emitted
    /// <see cref="LatticeMutation"/> carries
    /// <see cref="LatticeMutation.AtomicBatchSize"/> /
    /// <see cref="LatticeMutation.AtomicBatchIndex"/> identifying the
    /// emit's position within its enclosing atomic transaction. The
    /// saga stamps this once per per-key emit (including compensation
    /// rolls); single-key non-saga writes leave the key absent and the
    /// publish helpers stamp <c>0</c> / <c>0</c> verbatim. Internal -
    /// set through <see cref="LatticeAtomicBatchContext"/>.
    /// </summary>
    internal const string AtomicBatchRequestContextKey = "ol.batch";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry an optional
    /// per-saga <c>key -> globalIndex</c> map alongside the
    /// <see cref="AtomicBatchRequestContextKey"/> <c>(Size, BaseIndex)</c>
    /// pair. The map exists to preserve the saga's per-entry global
    /// <see cref="LatticeMutation.AtomicBatchIndex"/> contract through
    /// the <see cref="BPlusTree.Grains.LatticeGrain.SetManyAsync"/>
    /// shard-bucketing fan-out: <see cref="BPlusTree.Grains.LatticeGrain"/>
    /// re-groups the saga's flat entry list into per-shard buckets,
    /// then the leaf's batched commit path stamps each bucket-local
    /// position back to its saga-global index by looking up the entry's
    /// key in this map. Absent on non-saga writes; absent on saga
    /// writes whose entries all land on a single shard with contiguous
    /// indices (the publish helpers fall back to <c>BaseIndex + i</c>).
    /// Internal - set through <see cref="LatticeAtomicBatchContext"/>.
    /// </summary>
    internal const string AtomicBatchIndexMapRequestContextKey = "ol.batch.idx";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry an optional
    /// per-saga <c>key -> deltaBytes</c> map alongside the
    /// <see cref="AtomicBatchRequestContextKey"/> <c>(Size, BaseIndex)</c>
    /// pair. The map lets a single atomic-write saga stamp a
    /// <em>different</em> author-delta onto each per-entry emit (overriding
    /// the saga-wide <see cref="LatticeDeltaContext"/> carry) so flag-CRDT
    /// membership rows can each ride one cross-tree atomic write with their
    /// own enable-dot delta. The leaf-side publish helpers look each
    /// committed entry's key up in this map and prefer the per-key delta when
    /// present, falling back to the saga-wide carry otherwise. Absent on
    /// non-saga writes and on saga writes whose entries all stage plain
    /// last-writer-wins values. Internal - set through
    /// <see cref="LatticeAtomicBatchContext"/>.
    /// </summary>
    internal const string AtomicBatchDeltaMapRequestContextKey = "ol.batch.delta";

    /// <summary>
    /// Beside a staged CRDT change: the kind of value it is for, by key (issue #7094). A tree that declares no
    /// merge mode does not know it otherwise. A caller that could assert it could have a plain value read as a
    /// CRDT, so it is stripped from external clients. Set through <see cref="LatticeStagedKindContext"/>.
    /// </summary>
    internal const string AtomicBatchKindMapRequestContextKey = "ol.batch.kind";

    /// <summary>
    /// Beside a committed batch's values: the CRDT changes they were made with, by key (issue #7141). Set through
    /// <see cref="LatticeTerminalChangeContext"/>, and stripped from external clients.
    /// </summary>
    internal const string TerminalChangesRequestContextKey = "ol.term.changes";

    /// <summary>
    /// Beside a prepare that is copied, or a committed batch's values: by which order each value replaces the changes of
    /// others, by key (issue #7131). Set through <see cref="LatticeValueOrderContext"/>, and stripped from external clients.
    /// </summary>
    internal const string BatchValueOrdersRequestContextKey = "ol.batch.vorder";

    /// <summary>
    /// Beside a batch's prepares: its coordinator knows that a leaf can stage a change in the place of a delete, and asks for it (issue #7192). Set through
    /// <see cref="LatticeDeletesAsChangesContext"/>, and stripped from external clients.
    /// </summary>
    internal const string DeletesAsChangesRequestContextKey = "ol.batch.delchg";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry an optional
    /// per-saga set of keys that the in-flight atomic-write batch applies as
    /// <b>tombstone (delete)</b> writes rather than value (set) writes,
    /// alongside the <see cref="AtomicBatchRequestContextKey"/>
    /// <c>(Size, BaseIndex)</c> pair. The set lets a single atomic-write saga
    /// carry a mixed batch of upserts and deletes that flip visible (or roll
    /// back) on the same per-shard terminal: the leaf-side batched commit path
    /// looks each entry's key up in this set and, when present, stages a
    /// prepared tombstone (<see cref="MutationKind.Delete"/>) instead of a
    /// prepared value write. Absent on non-saga writes and on saga writes whose
    /// entries are all upserts (the common case), under which every entry is
    /// staged as a value set exactly as before. Internal - set through
    /// <see cref="LatticeAtomicBatchContext"/>.
    /// </summary>
    internal const string AtomicBatchDeleteSetRequestContextKey = "ol.batch.del";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the saga's
    /// authoritative touched-shard count from the
    /// <see cref="BPlusTree.Grains.AtomicWriteGrain"/> coordinator
    /// down into the per-shard terminal-mutation publish helpers, so
    /// each emitted <see cref="LatticeMutation"/> carries
    /// <see cref="LatticeMutation.AtomicShardCount"/> for the
    /// receiver-side cross-cluster all-or-nothing visibility gate.
    /// Stamped only at terminal-broadcast time; prepare-phase per-key
    /// writes and non-saga single-key writes leave the entry absent
    /// so the publish helpers stamp <c>0</c> verbatim. Internal - set
    /// through <see cref="LatticeAtomicShardCountContext"/>.
    /// </summary>
    internal const string AtomicShardCountRequestContextKey = "ol.shct";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the UTC tick by which
    /// an atomic-write saga must have recorded a commit decision for the
    /// caller that invoked it. Stamped by <see cref="BPlusTree.Grains.LatticeGrain"/>
    /// around each saga call from its own response timeout, persisted by the
    /// <see cref="BPlusTree.Grains.AtomicWriteGrain"/> on entry, and checked
    /// immediately before the commit decision. Internal - set through
    /// <see cref="LatticeSagaDecisionDeadlineContext"/>.
    /// </summary>
    internal const string SagaDecisionDeadlineRequestContextKey = "ol.saga.dl";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to flag the current logical
    /// call as a saga prepare-phase write. When set to <c>true</c>, the
    /// leaf grain's commit pipeline routes the mutation into the per-leaf
    /// in-memory pending-transaction map (keyed by
    /// <see cref="LatticeMutation.TransactionId"/>) rather than into the
    /// visible projection; reads filter pending entries out of view. A
    /// subsequent terminal <see cref="MutationKind.TxCommit"/> or
    /// <see cref="MutationKind.TxAbort"/> mutation flips or drops the
    /// pending entries on the leaf. Internal - set through
    /// <see cref="LatticePreparedContext"/>, and stripped from external clients
    /// (the facade skips admission control and the replicated-tree shape guard
    /// under it).
    /// </summary>
    internal const string PreparedRequestContextKey = "ol.prep";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to flag a saga prepare-phase
    /// write as <em>forwarded</em>: a shard-to-shard shadow-forward or a
    /// split's retroactive sweep replay, rather than the saga coordinator's own
    /// prepare. Its value is the logical tree id whose registry records the
    /// saga's decision. A forwarded prepare can reach the destination leaf after
    /// its saga decided, so the leaf checks that decision before bucketing it
    /// (issue #4445). Internal - set through
    /// <see cref="LatticeForwardedPrepareContext"/>, and stripped from external
    /// clients.
    /// </summary>
    internal const string ForwardedPrepareRequestContextKey = "ol.prep.fwd";

    /// <summary>
    /// Orleans <c>RequestContext</c> key that names the shard fold a call belongs to, by its
    /// operation id (issue #6987). Internal - set through <see cref="LatticeFoldOperationContext"/>,
    /// and stripped from external clients.
    /// </summary>
    internal const string FoldOperationRequestContextKey = "ol.prep.fold";

    /// <summary>
    /// Orleans <c>RequestContext</c> key marking the calls of a split's or fold's finalise
    /// drain (#6963). Internal - set through <see cref="LatticeFinaliseDrainContext"/>, and
    /// stripped from external clients.
    /// </summary>
    internal const string FinaliseDrainRequestContextKey = "ol.mig.fin";

    /// <summary>
    /// Orleans <c>RequestContext</c> key marking a shard root's read of a row that it sends to a
    /// resize's new tree (#7131). Internal - set through <see cref="LatticeMirroredRowContext"/>,
    /// and stripped from external clients.
    /// </summary>
    internal const string MirroredRowRequestContextKey = "ol.mir.row";

    /// <summary>
    /// Orleans <c>RequestContext</c> key marking a shard root's leaf reads for a scan or count
    /// that understands a dividing leaf's wider answer (#6966). Internal - set through
    /// <see cref="LatticeDividingReadContext"/>, and stripped from external clients.
    /// </summary>
    internal const string DividingReadRequestContextKey = "ol.scan.div";

    /// <summary>
    /// Request-context key that says the caller of a scan or a count asks again when a leaf refuses
    /// because a committed value has not arrived there yet. See <see cref="LatticeMissingValueContext"/>.
    /// </summary>
    internal const string MissingValueRequestContextKey = "ol.scan.miss";

    /// <summary>
    /// Request-context key that says the caller has been refused by an opening leaf before and asks again.
    /// See <see cref="LatticeOpeningLeafContext"/>.
    /// </summary>
    internal const string OpeningLeafRequestContextKey = "ol.leaf.again";

    /// <summary>
    /// <see cref="Orleans.Runtime.RequestContext"/> key carrying a create intent
    /// for one leaf: the string form of the leaf's grain id. A leaf whose state row
    /// is missing writes a first row only under an intent naming it, so a leaf whose
    /// row was lost cannot be silently re-created empty by a call that merely
    /// reaches it (issue #4654). Internal - set through
    /// <see cref="LatticeNewLeafIntentContext"/> by the paths that create leaves
    /// (shard bootstrap, leaf split, bulk load, recovery reseed), and stripped from
    /// external clients.
    /// </summary>
    internal const string NewLeafIntentRequestContextKey = "ol.leaf.new";
    /// <summary>
    /// Orleans <c>RequestContext</c> key naming the shard
    /// (<c>{physicalTreeId}/{shardIndex}</c>) the routing tier dispatched a saga
    /// prepare-phase write to (issue #4522). A leaf treats the prepare stamp it
    /// mints as the prepare's original stamp only when this value equals its own
    /// shard. A shard-to-shard forward inherits the value of the shard it left,
    /// so it never matches its destination, and a caller that predates the key
    /// sets nothing. Either way the prepare stays unmarked and keeps the
    /// pre-#4522 terminal drain. Internal - set through
    /// <see cref="LatticeOriginalPrepareStampContext"/>, and stripped from
    /// external clients.
    /// </summary>
    internal const string PreparedRouteRequestContextKey = "ol.prep.route";

    /// <summary>
    /// Orleans <c>RequestContext</c> key carrying each key's original saga
    /// prepare stamp (a key to <see cref="HybridLogicalClock"/> map) to a leaf
    /// that is about to bucket a forwarded prepare or apply a committed-values
    /// backstop (issue #4522). The leaf buckets a forwarded prepare AT the
    /// carried stamp, and installs a backstop value only over a row stamped
    /// below it, at that stamp. Internal - set through
    /// <see cref="LatticeOriginalPrepareStampContext"/>, and stripped from
    /// external clients.
    /// </summary>
    internal const string OriginalPrepareStampsRequestContextKey = "ol.prep.stamp";

    /// <summary>
    /// Orleans <c>RequestContext</c> key naming the keys of a committed saga that are deletes,
    /// beside the terminal's committed values (issue #6990). Internal - set through
    /// <see cref="LatticeTerminalDeleteContext"/>, and stripped from external clients.
    /// </summary>
    internal const string TerminalDeletesRequestContextKey = "ol.term.del";

    /// <summary>
    /// Orleans <c>RequestContext</c> key naming the keys that a committed batch's end leaves out because the shard that had them
    /// has a newer row (issue #7131). Internal - set through <see cref="LatticeTerminalReplacedContext"/>, and stripped from external clients.
    /// </summary>
    internal const string TerminalReplacedRequestContextKey = "ol.term.replaced";

    /// <summary>
    /// Orleans <c>RequestContext</c> key saying on which deletes the CRDT changes of a committed batch's end were made
    /// (issue #7131). Internal - set through <see cref="LatticeTerminalMadeOnContext"/>, and stripped from external clients.
    /// </summary>
    internal const string TerminalMadeOnRequestContextKey = "ol.term.madeon";

    /// <summary>
    /// Orleans <c>RequestContext</c> key naming, for copied rows, the open batches that delete a key or write it as a plain value
    /// (issue #7131). Internal - set through <c>CopyBatch</c>, and stripped from external clients.
    /// </summary>
    internal const string CopyOpenReplacementsRequestContextKey = "ol.copy.replacements";

    /// <summary>
    /// <see cref="Orleans.Runtime.RequestContext"/> key that marks a whole-row
    /// merge whose CRDT rows the destination leaf joins into its own rather than
    /// resolving last-writer-wins: the online-resize and online-snapshot mirror
    /// of a source's applied rows, and that copy's drain (issue #4618). Internal
    /// - set through <see cref="LatticeCrdtJoinMergeContext"/>, and stripped
    /// from external clients.
    /// </summary>
    internal const string CrdtJoinMergeRequestContextKey = "ol.crdt.join";

    /// <summary>
    /// What the sender of copied rows knows of them, beside the merge call (see <c>CopyBatch</c>): the newest delete
    /// under each. A caller that could assert it could make a leaf drop amounts, so it is stripped from external clients.
    /// </summary>
    internal const string CopyDeletesRequestContextKey = "ol.copy.deletes";

    /// <summary>As <see cref="CopyDeletesRequestContextKey"/>: rows stamped up to here may stand on a delete the sender does not know.</summary>
    internal const string CopyDeletesUnknownUpToRequestContextKey = "ol.copy.deletes-unknown-up-to";

    /// <summary>As <see cref="CopyDeletesRequestContextKey"/>: the kind of each row, where it is not the tree's.</summary>
    internal const string CopyKindsRequestContextKey = "ol.copy.kinds";

    /// <summary>As <see cref="CopyDeletesRequestContextKey"/>: the kind the whole tree is declared for.</summary>
    internal const string CopyTreeKindRequestContextKey = "ol.copy.tree-kind";

    /// <summary>The batches that are open on copied rows where they come from (<see cref="LwwEntry.OpenChanges"/>), for the rows whose sender says so.</summary>
    internal const string CopyOpenChangesRequestContextKey = "ol.copy.open-changes";

    /// <summary>The copied rows that a leaf of v10.6.0 has sent, which says nothing about its rows.</summary>
    internal const string CopySilentRowsRequestContextKey = "ol.copy.silent-rows";

    /// <summary>Whoever reads the open batches of a leaf passes a decided one on with its changes. A coordinator of v10.6.0 does not, and does not say so.</summary>
    internal const string SweepTakesChangesRequestContextKey = "ol.sweep.takes-changes";

    /// <summary>With the open batches, when each of those was prepared.</summary>
    internal const string CopyOpenChangesPreparedAtRequestContextKey = "ol.copy.open-changes-prepared-at";

    /// <summary>
    /// <see cref="Orleans.Runtime.RequestContext"/> key that keeps a whole-row merge from the
    /// mutation observers: a bulk append that fills the shard's last leaf. Internal - set through
    /// <see cref="LatticeSilentMergeContext"/>, and stripped from external clients.
    /// </summary>
    internal const string SilentMergeRequestContextKey = "ol.merge.silent";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to communicate the WAL
    /// offset of the mutation currently being driven through
    /// <c>ILeafProjection.Apply</c>. The replay coordinator stamps the
    /// offset before each Apply call so the leaf can record per-prepare
    /// offsets in its pending-transaction map and clamp the projection
    /// checkpoint back to <c>min(highest contiguous Apply'd offset,
    /// (min unresolved prepare offset) - 1)</c> - preventing crash
    /// recovery from advancing past an unresolved saga prepare and
    /// silently losing its writes when the terminal mark eventually
    /// arrives. Internal - set through <see cref="LatticeApplyOffsetContext"/>.
    /// </summary>
    internal const string ApplyOffsetRequestContextKey = "ol.aoff";

    /// <summary>
    /// Companion to <see cref="ApplyOffsetRequestContextKey"/> carrying
    /// the WAL <em>partition</em> from which the in-flight Apply'd
    /// mutation was read. Required when
    /// <see cref="LatticeOptions.WalPartitions"/> is greater than
    /// <c>1</c>: each partition advances its own checkpoint independently
    /// and the leaf's per-prepare offset map records (partition, offset)
    /// pairs so the per-partition projection-checkpoint clamp
    /// (<c>min unresolved prepare offset for partition - 1</c>) does not
    /// confuse offsets from disjoint partition offset spaces. Unset on
    /// the single-partition shape and treated as partition <c>0</c>
    /// by every reader for wire-compat. Internal - set through
    /// <see cref="LatticeApplyOffsetContext"/>.
    /// </summary>
    internal const string ApplyOffsetPartitionRequestContextKey = "ol.aoff.p";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry a per-scan
    /// snapshot of <see cref="BPlusTree.ITxRegistryGrain"/> decisions
    /// from a lattice-level read fan-out down into every per-shard
    /// leaf participating in the scan. When set, leaf read paths use
    /// the pre-fetched snapshot in place of an independent
    /// <c>GetStatusManyAsync</c> RPC, ensuring every leaf in the same
    /// scan applies the same registry decision view (linearizable scan
    /// over the registry's <c>InFlight</c>→<c>Committed</c>
    /// transition). Internal - set through
    /// <see cref="LatticeRegistrySnapshotContext"/>, and stripped from external
    /// clients.
    /// </summary>
    internal const string RegistrySnapshotRequestContextKey = "ol.txregsnap";

    /// <summary>
    /// Orleans <c>RequestContext</c> key marking a multi-key read fan-out whose
    /// registry snapshot could not be fetched or verified (issue #3641). Under
    /// it a leaf that would have to resolve a prepared key throws
    /// <see cref="LatticeTransactionOutcomeUnavailableException"/> instead of
    /// resolving the saga on its own. Internal - set through
    /// <see cref="LatticeRegistrySnapshotContext"/>, and stripped from external
    /// clients.
    /// </summary>
    internal const string RegistrySnapshotUnavailableRequestContextKey = "ol.txregsnapna";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the caller-
    /// supplied <see cref="LatticeIdempotencyKey"/> through the public
    /// <see cref="ILattice"/> mutating entry-points so retries of the
    /// same logical operation collapse through the WAL-append HWM dedup,
    /// the LWW merge rule, and the
    /// <see cref="PnCounterAccessor"/> counter-side dedup guard.
    /// Internal - set through <see cref="LatticeIdempotencyContext"/>.
    /// </summary>
    internal const string IdempotencyKeyRequestContextKey = "ol.idk";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the
    /// compaction-pass trigger label (<c>reminder</c> / <c>ratio</c> /
    /// <c>size</c> / <c>operator</c>) from
    /// <see cref="BPlusTree.Grains.TombstoneCompactionGrain"/> down into
    /// <see cref="BPlusTree.Grains.BPlusLeafGrain"/>'s
    /// <c>CompactTombstonesAsync</c> body so per-leaf instruments
    /// (<see cref="LatticeMetrics.LeafCompactionDuration"/>,
    /// <see cref="LatticeMetrics.LeafTombstonesReaped"/>,
    /// <see cref="LatticeMetrics.LeafTombstonesExpired"/>,
    /// <see cref="LatticeMetrics.CompactionLeavesVisited"/>) can be
    /// tagged with the originating trigger when at least one policy
    /// knob is non-default. Internal - set through
    /// <see cref="LatticeCompactionTriggerContext"/>.
    /// </summary>
    internal const string CompactionTriggerRequestContextKey = "ol.ctrig";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the
    /// compaction-pass walk-path label (<c>walk</c> for the legacy
    /// leaf-chain traversal, <c>dirty-set</c> for the shard-root
    /// dirty-leaves fast path) from
    /// <see cref="BPlusTree.Grains.TombstoneCompactionGrain"/> down into
    /// <see cref="BPlusTree.Grains.BPlusLeafGrain"/>'s
    /// <c>CompactTombstonesAsync</c> body so per-leaf instruments
    /// (<see cref="LatticeMetrics.CompactionLeavesVisited"/> and the
    /// per-leaf trigger-tagged variants) can be tagged with the
    /// originating walk path. Internal - set through
    /// <see cref="LatticeCompactionPathContext"/>.
    /// </summary>
    internal const string CompactionPathRequestContextKey = "ol.cpath";

    /// <summary>
    /// <see cref="Orleans.Runtime.RequestContext"/> key carrying the id of the
    /// leaf whose replay issued a commit-log slice read (issue #5877), so the
    /// partition's replay coordinator can track how far each reader has got and
    /// keep the pages it will read next. Internal - set through
    /// <see cref="BPlusTree.Grains.LeafReplayReaderContext"/>.
    /// </summary>
    internal const string ReplayReaderRequestContextKey = "ol.rrdr";

    /// <summary>
    /// <see cref="Orleans.Runtime.RequestContext"/> key carrying, beside
    /// <see cref="ReplayReaderRequestContextKey"/>, the shard index a replaying leaf
    /// judges records by when it has no shard map and falls back to each record's stamped
    /// shard index (issue #6166). The replay coordinator passes it to the WAL shard's
    /// skip, which may then pass records stamped for other shards. Absent, nothing is
    /// passed on that axis. Internal - set through
    /// <see cref="BPlusTree.Grains.LeafReplayReaderContext"/>.
    /// </summary>
    internal const string ReplayStampedShardRequestContextKey = "ol.rrss";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry an optional
    /// server-side predicate IR (<see cref="LatticePredicateNode"/>) from a
    /// typed predicate overload on the extension layer down into the leaf
    /// read / scan / conditional-mutation paths, so non-matching values are
    /// filtered server-side before they cross the wire. When the key is
    /// absent (the default) every operation behaves exactly as its
    /// un-predicated form. Internal - set through
    /// <see cref="LatticePredicateContext"/>.
    /// </summary>
    internal const string PredicateRequestContextKey = "ol.pred";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the cross-tree
    /// atomic write's <c>(operationId, participants)</c> pair from the
    /// <see cref="BPlusTree.Grains.AtomicWriteGrain"/> sub-saga down into
    /// the per-shard terminal-mutation publish helpers, so each emitted
    /// cross-tree terminal <see cref="LatticeMutation"/> /
    /// <c>WalRecord</c> carries
    /// <see cref="LatticeMutation.CrossTreeOperationId"/> and
    /// <see cref="LatticeMutation.CrossTreeParticipants"/> for the
    /// receiver-side cross-tree visibility barrier. Stamped only on the
    /// terminal broadcast of a cross-tree sub-saga; single-tree saga
    /// terminals and non-saga writes leave the entry absent. Internal -
    /// set through <see cref="LatticeCrossTreeTerminalContext"/>.
    /// </summary>
    internal const string CrossTreeTerminalRequestContextKey = "ol.xt";

    /// <summary>
    /// Orleans <c>RequestContext</c> key set by the materialised-view maintainer
    /// (and the view cross-tree coordinator) for the duration of a turn that
    /// writes to a view tree, marking those writes as maintainer-authorised so the
    /// public <see cref="ILattice"/> write guard admits them while still rejecting
    /// direct user writes to <c>view-*</c> trees. Internal - set through
    /// <see cref="Views.ViewWriteContext"/>. The flag propagates across grain calls
    /// (including the cross-tree atomic-write saga) because <c>RequestContext</c>
    /// flows automatically on outgoing calls.
    /// </summary>
    internal const string ViewWriteRequestContextKey = "ol.vw";

    /// <summary>
    /// Orleans <c>RequestContext</c> key set by the materialised-view read handle
    /// (and the maintainer's own view-tree reads, e.g. digest computation) for the
    /// duration of a turn that reads a view tree, marking those reads as authorised
    /// so the public <see cref="ILattice"/> content-read guard admits them while
    /// still rejecting direct user reads of <c>view-*</c> trees (whose active
    /// generation a rebuild can swap underneath a raw bind). Internal - set through
    /// <see cref="Views.ViewReadContext"/>. The flag propagates across grain calls
    /// because <c>RequestContext</c> flows automatically on outgoing calls.
    /// </summary>
    internal const string ViewReadRequestContextKey = "ol.vr";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to carry the opaque caller
    /// credential (a <see cref="LatticeCredential"/>) from the client edge
    /// down to the silo so the Membership layer can later resolve it into a
    /// subject. Purely a transport seam - the core library never reads it, so
    /// an unset credential adds no cost and changes no read/write semantics. A
    /// library-internal system-origin call carries no user credential (see the
    /// suppression contract on <see cref="LatticeCredentialContext"/>). Public
    /// callers set this through <see cref="LatticeCredentialContext"/>; they
    /// should never touch this key directly.
    /// </summary>
    internal const string CredentialRequestContextKey = "ol.cred";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to positively mark the current
    /// logical call as <em>system-origin</em> (infrastructure-authored:
    /// maintenance, replication-apply, or a saga leg) so the access-gate
    /// enforcement point can skip authorization for it and never self-block.
    /// Distinct from the maintenance-mutation flag
    /// (<see cref="MaintenanceRequestContextKey"/>, which only sets
    /// <see cref="LatticeMutation.Category"/>) and from an absent credential
    /// (which is ambiguous between an anonymous user and a system call). Set
    /// through <see cref="LatticeAccessGateContext"/>; consumers read
    /// <see cref="LatticeAccessGateContext.IsSystemOrigin"/> rather than this
    /// key directly.
    /// </summary>
    internal const string AccessGateSystemOriginRequestContextKey = "ol.sysorig";

    /// <summary>
    /// Orleans <c>RequestContext</c> key carrying the authenticated principal a
    /// trusted server-side writer resolved for the current write, so the leaf can
    /// record it on the write's history revision (issue #6394). Internal - set
    /// through <see cref="LatticeAuthorContext"/>, honoured only under a
    /// system-origin scope, and stripped from external clients.
    /// </summary>
    internal const string AuthorPrincipalRequestContextKey = "ol.author";

    /// <summary>
    /// Orleans <c>RequestContext</c> key used to positively mark the current
    /// inbound grain call as originating from <em>inside</em> the cluster's trust
    /// boundary (a silo-to-silo / grain-to-grain hop) rather than from an external
    /// Orleans client. It is re-derived fresh at every silo hop by
    /// <see cref="LatticeCapabilityStrippingCallFilter"/> from the actual caller
    /// identity - it is never trusted from the wire - so a malicious client cannot
    /// forge it. The internal-origin assertion on the shard / leaf grains
    /// (<see cref="LatticeInternalOriginContext.IsInternalGrainOrigin"/>) reads it
    /// to reject a direct external grain call that tries to bypass the facade's
    /// access gate. Present only when the authorization layer is registered; a
    /// no-auth cluster never sets or reads it.
    /// </summary>
    internal const string InternalGrainOriginRequestContextKey = "ol.igo";

    /// <summary>
    /// Orleans <c>RequestContext</c> key carrying the logical tree ID that a
    /// <c>LatticeGrain</c> activation is currently routing an operation for.
    /// Stamped by the routing tier on every shard-grain resolution
    /// (<c>GetShardGrain</c> / <c>GetShardGrainByIndex</c>) with the
    /// activation's own <c>TreeId</c>, so it flows downstream to every shard
    /// call in the same turn.
    /// <para>
    /// A shard whose <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.RetainedRedirect"/>
    /// is set (its physical tree was superseded by a shadow-cutover restore but
    /// retained for revert) reads this marker to distinguish
    /// <em>logical-alias-routed</em> traffic - which must self-heal onto the
    /// destination tree via <see cref="StaleTreeRoutingException"/> - from
    /// direct-physical access and internal maintenance, which must keep
    /// reading the retained tree. When the marker equals the shard's own
    /// physical tree ID (direct-physical access) or is absent (maintenance
    /// firing directly on the shard) the redirect gate is a no-op. The routing
    /// tier overwrites any client-supplied value, and
    /// <see cref="Orleans.Lattice.LatticeCapabilityStrippingCallFilter"/> strips it
    /// from external client calls, so it cannot be forged.
    /// </para>
    /// </summary>
    internal const string RoutedLogicalTreeIdRequestContextKey = "ol.rlt";

    /// <summary>
    /// Physical target paired with <see cref="RoutedLogicalTreeIdRequestContextKey"/>
    /// when mutation observers are registered. Publishers honour the logical
    /// identity only when this value ordinally matches their own physical tree,
    /// so inherited context cannot relabel a write to another backing tree.
    /// Stripped from external client calls with its logical companion.
    /// </summary>
    internal const string RoutedPhysicalTreeIdRequestContextKey = "ol.rpt";

    /// <summary>
    /// Orleans <c>RequestContext</c> key that names the tree a bulk load or append is for (issue #7153). A copy of the
    /// tree that was replaced and is kept refuses such a call, as it refuses one with
    /// <see cref="RoutedLogicalTreeIdRequestContextKey"/>. That key does not fit here: a shard asks a call that has it for
    /// the tree's incarnation as well, which a streaming load does not know. It can only lead to a refusal, so it is not
    /// a capability.
    /// </summary>
    internal const string BulkTreeIdRequestContextKey = "ol.blt";

    /// <summary>
    /// Orleans <c>RequestContext</c> key of a bulk append whose entries another copy of the tree may have taken before
    /// (issue #7153). It carries the stamp at which the call began, and the shard merges the entries under it, so that
    /// they replace no row and no delete that is newer. A shard on an earlier build appends them as new.
    /// </summary>
    internal const string BulkSentAgainRequestContextKey = "ol.bsa";

    /// <summary>
    /// Orleans <c>RequestContext</c> key carrying the registry lineage (a boxed
    /// <see cref="Guid"/>) of the incarnation a <c>LatticeGrain</c> activation
    /// routed an operation under (issue #6903). Stamped beside
    /// <see cref="RoutedLogicalTreeIdRequestContextKey"/> only for a tree whose
    /// registration re-created a purged id
    /// (<see cref="Orleans.Lattice.BPlusTree.State.TreeRegistryEntry.RecreatedAfterPurge"/>)
    /// and routed to its own shards, never through an alias. A shard root of such a
    /// tree refuses a routed call whose stamp differs from the incarnation it was
    /// seeded under, so a router still holding the purged tree's shard map refreshes
    /// instead of misplacing the write. Stripped from external client calls with its
    /// logical companion.
    /// </summary>
    internal const string RoutedIncarnationRequestContextKey = "ol.rli";

    /// <summary>
    /// Orleans <c>RequestContext</c> key that carries the physical tree an
    /// atomic-write saga's prepared writes are bound to (issues #4358, #4369).
    /// The saga stamps it around its prepare dispatch; the routing tier takes it
    /// on receipt, refuses to place the prepared batch on any other physical
    /// copy (raising <see cref="StaleTreeRoutingException"/> so the saga
    /// re-binds), and hands it on only to the shards of the bound copy, which
    /// admit the batch even while an online resize fences them. Because of that
    /// admission it is a capability, stripped from external client calls by
    /// <see cref="Orleans.Lattice.LatticeCapabilityStrippingCallFilter"/>.
    /// See <see cref="Orleans.Lattice.LatticeAtomicBindingContext"/>.
    /// </summary>
    internal const string AtomicBoundPhysicalTreeRequestContextKey = "ol.abp";

    /// <summary>
    /// Request-context keys binding a receiver-bootstrap apply for one logical
    /// tree to its staged physical copy. Internal and stripped from external
    /// callers by <see cref="LatticeCapabilityStrippingCallFilter"/>.
    /// </summary>
    internal const string BootstrapShadowLogicalTreeRequestContextKey = "ol.bstr.t";
    internal const string BootstrapShadowPhysicalTreeRequestContextKey = "ol.bstr.p";

    /// <summary>
    /// Request-context key marking an apply as part of a receiver bootstrap
    /// drain. Set by the replication package's bootstrap coordinator for the
    /// lifetime of a drain. The core reads it only to judge a drained
    /// last-writer-wins row at the write interceptor (issue #5551), which a
    /// steady-state plain replicated write is not, so the mark can only add
    /// enforcement, never remove it.
    /// </summary>
    internal const string BootstrapApplyRequestContextKey = "ol.bootapp";

    /// <summary>
    /// Orleans <c>RequestContext</c> key that carries the caller's active
    /// <see cref="TenantId"/> from the client edge down to the silo so a
    /// tenant-aware choke point can scope the operation to the tenant's
    /// namespace. The value is an Orleans-serializable <see cref="TenantId"/>,
    /// so it flows on every outgoing grain call and propagates across hops.
    /// Purely a transport seam - the core library ships only the no-op
    /// <see cref="NullTenantContextResolver"/>, which ignores this key and
    /// resolves the reserved <see cref="TenantId.Default"/>, so an unset active
    /// tenant adds no cost and changes no read/write semantics. The tenancy
    /// add-on's real resolver reads this key and validates it against the
    /// subject's membership. Public callers set this through
    /// <see cref="LatticeActiveTenantContext"/>; they should never touch this
    /// key directly.
    /// </summary>
    internal const string ActiveTenantRequestContextKey = "ol.atid";
}
