namespace Orleans.Lattice;

/// <summary>
/// Centralized Orleans serialization alias constants for all grain state
/// and serializable types. Each alias is a short, fixed string
/// that provides a stable wire-format identity independent of CLR type names.
/// Every constant must use the <c>ol.</c> prefix, be at most 6 characters,
/// and be unique - these invariants are enforced by <c>TypeAliasesTests</c>.
/// </summary>
internal static class TypeAliases
{
    internal const string AliasRoutingMoveState = "ol.arm";
    // Primitives
    internal const string HybridLogicalClock = "ol.hlc";
    internal const string LwwValue = "ol.lwv";
    internal const string SplitState = "ol.sps";
    internal const string StateDelta = "ol.sd";
    internal const string VersionVector = "ol.vv";
    internal const string OrSet = "ol.ors";
    internal const string OrSetDot = "ol.osd";
    internal const string PnCounter = "ol.pnc";
    internal const string MvRegister = "ol.mvr";
    internal const string MvRegisterDot = "ol.mvd";
    internal const string OrMap = "ol.orm";
    internal const string OrMapEntry = "ol.ome";
    internal const string Rga = "ol.rga";
    internal const string RgaNode = "ol.rgn";
    internal const string RgaDelta = "ol.rgd";
    internal const string RgaDeltaNode = "ol.rgi";
    internal const string OrFlag = "ol.orf";
    internal const string RwFlag = "ol.rwf";
    internal const string GCounter = "ol.gc";
    internal const string GSet = "ol.gs";
    internal const string RwSet = "ol.rws";
    internal const string BoundedRegister = "ol.mxr";
    internal const string LeafDeliveryCursor = "ol.ldc";

    // Opt-in idempotency-key surface (carried on the ambient
    // RequestContext via LatticeIdempotencyContext so retries of the
    // same logical operation collapse through the existing WAL HWM /
    // LWW / PnCounter dedup paths).
    internal const string LatticeIdempotencyKey = "ol.idk";

    // Opt-in caller-credential surface (carried on the ambient
    // RequestContext via LatticeCredentialContext so the Membership layer
    // can later resolve it into a subject; the core library never reads it).
    internal const string LatticeCredential = "ol.cdl";

    // Resolved caller identity produced by the Membership layer from a
    // credential. Defined in core (not Membership) because the later
    // access-gate seam references it and core cannot depend on Membership.
    internal const string LatticeSubject = "ol.sub";

    // Multi-tenancy (opt-in): the tenant identity value type. The core
    // library defines the primitive and the null tenant seams so a cluster
    // with no tenancy add-on resolves the reserved 'default' tenant and
    // behaves byte-for-byte as today; the tenancy package fills the seams.
    internal const string TenantId = "ol.tid";

    // Delegated tenant access administration (opt-in): the reserved
    // tenant-group id grammar t/{tenant}/{name}. Core-owned so membership,
    // auth and tenancy share one parser without referencing each other.
    internal const string LatticeTenantGroupId = "ol.tgi";

    // Multi-tenancy (opt-in): the fail-closed denial thrown at the ILattice
    // tenant-resolution boundary when the active-tenant context resolver
    // denies an operation (an absent or invalid active tenant). Serializable
    // so it round-trips if the deny is surfaced from a resolver consulted on
    // a grain-call path.
    internal const string LatticeTenantAccessDenied = "ol.tad";

    // Access-gate enforcement: the fail-closed denial the public write /
    // delete / CRDT / atomic / range-delete / bulk-load / lifecycle surface
    // throws when the registered access gate denies the caller. Serialized so
    // the denial propagates intact from the enforcing grain back to the client.
    internal const string LatticeAuthorizationDenied = "ol.azd";
    internal const string LatticeTreeOwnershipDenied = "ol.tod";

    // The durable admin audit trail (#3638): the record a privileged auth/admin
    // decision or mutation writes to the reserved sys-admin-audit tree, its
    // enumerations, and the fail-closed exception raised when the intent cannot
    // be written.
    internal const string LatticeAdminAuditRecord = "ol.adr";
    internal const string LatticeAdminAuditAction = "ol.ada";
    internal const string LatticeAdminAuditOutcome = "ol.ado";
    internal const string LatticeAdminAuditActorKind = "ol.adk";
    internal const string LatticeAdminAuditTargetKind = "ol.adt";
    internal const string LatticeAdminAuditUnavailable = "ol.adu";

    // Write-path interceptor: the fail-closed rejection the public write / CRDT
    // / atomic / bulk-load surface throws when the registered write interceptor
    // rejects (or, in an atomic batch, dead-letters) an incoming value.
    // Serialized so the rejection propagates intact from the enforcing grain
    // back to the client.
    internal const string LatticeWriteRejected = "ol.wrj";

    // BPlusTree State
    internal const string ChildEntry = "ol.ce";
    internal const string InternalNodeState = "ol.ins";
    internal const string LeafNodeState = "ol.lns";
    internal const string DiscardedSagaPrepare = "ol.dsp";
    internal const string LeafSnapshotBlob = "ol.lsb";
    internal const string LeafSnapshotRow = "ol.lsr";
    internal const string LeafSnapshotSegment = "ol.lss";
    internal const string LeafSnapshotSaveOutcome = "ol.lsk";
    internal const string LeafSnapshotSegmentRange = "ol.lsg";
    internal const string SnapshotShardBaseline = "ol.ssb";
    internal const string LeafBaselineFreeze = "ol.bsf";
    internal const string LeafBaselinePendingEntry = "ol.bpe";
    internal const string SnapshotBaselineCaptureResult = "ol.sbc";
    internal const string ShardRootState = "ol.srs";
    internal const string DirtyLeavesSnapshot = "ol.dls";
    internal const string LeafCompactionResult = "ol.lcr";
    internal const string PendingBulkGraft = "ol.pbg";
    internal const string GraftEntry = "ol.ge";
    internal const string BulkLoadBegun = "ol.blb";
    internal const string ReplacedRoot = "ol.rpr";
    internal const string PendingChildLink = "ol.pcl";
    internal const string TombstoneCompactionState = "ol.tcs";
    internal const string TreeDeletionState = "ol.tds";
    internal const string TreeDeletionSnapshot = "ol.tdn";
    internal const string PhysicalTreeRetention = "ol.ptr";
    internal const string TreeResizeState = "ol.trs";
    internal const string ResizePhase = "ol.rp";
    internal const string TreeResizeUndoState = "ol.tru";
    internal const string ResizeUndoProgress = "ol.rup";
    internal const string ResizeProgress = "ol.rzg";
    internal const string ResizeStatusSnapshot = "ol.rzs";
    internal const string SnapshotProgress = "ol.sng";
    internal const string ReshardProgress = "ol.rxg";
    internal const string TreeRegistryEntry = "ol.tre";
    internal const string TreeSnapshotState = "ol.tss";
    internal const string SnapshotPhase = "ol.snp";
    internal const string RoutingTableSnapshot = "ol.rts";
    internal const string SnapshotMode = "ol.snm";
    internal const string TreeMergeState = "ol.tms";
    internal const string HotShardMonitorState = "ol.hms";
    internal const string ClusterSplitConcurrencyState = "ol.csc";
    internal const string TreeSplitFootprint = "ol.tsf";
    internal const string SplitActivityReport = "ol.spa";

    // BPlusTree
    internal const string SplitResult = "ol.sr";
    internal const string KeysPage = "ol.kp";
    internal const string GetOrSetResult = "ol.gsr";
    internal const string EntriesPage = "ol.ep";
    internal const string CasResult = "ol.cas";
    internal const string CrdtApplyResult = "ol.cap";
    internal const string Versioned = "ol.ver";
    internal const string VersionedValue = "ol.vvl";
    internal const string GatedMultiReadResult = "ol.gmr";
    internal const string OptimisticReadResult = "ol.orr";
    internal const string LatticeRangeReadGateCoverage = "ol.rrc";
    internal const string ShardHotness = "ol.sh";
    internal const string ShardSamplingStatus = "ol.shs";
    internal const string ShardMap = "ol.sm";
    internal const string RoutingInfo = "ol.ri";
    internal const string ShardCountResult = "ol.scr";

    // Adaptive shard splitting
    internal const string TreeShardSplitState = "ol.sss";
    internal const string ShardSplitInProgress = "ol.sip";
    internal const string FoldAdmission = "ol.fad";
    internal const string ShardSplitPhase = "ol.sph";
    internal const string StaleShardRouting = "ol.ssr";
    internal const string ShardActivationTimeout = "ol.sat";
    internal const string ShardRootDeactivating = "ol.sdx";

    // Range-scan page-fill stall surface. Thrown by ShardRootGrain when a
    // single page fill exceeds MaxScanPageStallDuration end to end, so the
    // deliberately non-reentrant shard is released instead of being held for
    // an unbounded time by one slow await (issue 2002). Serializable because
    // range scans are routinely driven cross-silo.
    internal const string ScanPageStalled = "ol.spt";

    // A read whose result depends on a saga outcome the per-tree transaction
    // registry could not be reached to establish (issues 2215, 3641).
    // Serializable because reads are routinely driven cross-silo.
    internal const string TransactionOutcomeUnavailable = "ol.tou";

    // Online shard consolidation (the inverse of an adaptive split).
    internal const string TreeShardConsolidationState = "ol.cns";
    internal const string ShardConsolidationPhase = "ol.cnp";
    internal const string ShardConsolidationProgress = "ol.cnr";
    internal const string ShardConsolidationPlan = "ol.cnl";
    internal const string ShardFoldNote = "ol.cnf";

    // Automatic over-split healing (the orchestrator that drives consolidation).
    internal const string ShardHealingOrchestratorState = "ol.hls";
    internal const string ShardHealingDecision = "ol.hld";
    internal const string ShardHealingReport = "ol.hlr";

    // Leaf projection staleness surface. Thrown by BPlusLeafGrain during
    // activation (ReplayWalSinceCheckpointAsync) when the durable projection
    // checkpoint has fallen off / diverged from the per-shard WAL and the
    // ProjectionRebuildPolicy elects to surface rather than auto-recover.
    // Serializable because leaf activation is routinely driven cross-silo
    // (data API, replication digest probe), so the fault must round-trip as
    // this typed exception instead of an opaque CodecNotFoundException.
    internal const string LeafProjectionStale = "ol.lps";

    // Lattice host / silo shutdown back-pressure surface. Thrown by
    // any public ILattice operator that cannot complete because the
    // owning silo's WalCommitLogWriter is draining (host shutdown).
    internal const string LatticeShuttingDown = "ol.lsd";

    // Lattice steady-state saturation back-pressure surface. Thrown by
    // the WAL writer admission gate when the per-tree saturation signal
    // reports Saturated for longer than WalAdmissionSaturationWaitBudget
    // and by the atomic-write saga when the same regime persists past
    // the saga's quiesce budget. Distinct from LatticeShuttingDown:
    // saturation is a transient regime the operator can recover from by
    // reducing offered load or scaling storage; shutdown is a one-way
    // transition for that silo activation.
    internal const string LatticeSaturated = "ol.lsa";

    // Which admission seam raised a LatticeSaturated. The seams share one
    // exception type because they share one caller contract, but they differ
    // on whether an automatic retry amplifies: only the replay-permit seam
    // refuses before the caller has done any work. Additive to the exception
    // (a host predating it deserialises Unspecified), so the alias is new
    // rather than a change to ol.lsa.
    internal const string LatticeSaturationSource = "ol.lso";

    // Idempotency-key-reuse misuse surface. Thrown by the atomic-write saga and
    // the cross-tree transaction coordinator when a caller-supplied operationId
    // is re-submitted with a different key set (or, cross-tree, a different tree
    // or key set) than the first submission bound to it. A deterministic caller
    // error (client-side misuse of the idempotency key), distinct from a genuine
    // server-side saga failure - the API bindings map it to a client-error status.
    internal const string LatticeIdempotencyKeyMismatch = "ol.ikm";

    // Unregistered OR-Map CRDT shape surface. Thrown by the leaf grain's typed
    // CRDT apply / prepared-fold paths when an OR-Map verb targets a tree whose
    // host never registered the (TKey, TValue) shape via AddOrMapShape. A
    // deterministic host-configuration precondition, distinct from a genuine
    // server-side fault - the API bindings map it to a client-error status.
    internal const string LatticeCrdtShapeNotRegistered = "ol.csn";

    // A user-origin call named a tree inside a reserved, internally-composed
    // namespace (_lattice_, sys-, or the structural tenant namespace t/) or the
    // reserved all-trees sentinel. A deterministic caller-side precondition, not a
    // server fault - the API bindings map it to a client-error status.
    internal const string LatticeReservedTreeNamespace = "ol.rtn";

    // A registry verb that changes an existing tree's row (shard map, per-tree
    // configuration, WAL placement, digest latch) refused because the tree has no
    // row - never registered, or purged. It never creates one (issue #4230).
    internal const string LatticeTreeNotRegistered = "ol.tnr";

    // Per-tree admission-control quota surface. Thrown by the public ILattice
    // write guard when a locally-authored write is refused because the tree's
    // cached live-key count or estimated-byte footprint has reached the
    // configured MaxLiveKeys / MaxEstimatedBytes cap. A recoverable back-off
    // signal (the caller should reduce the tree's live footprint or raise the
    // cap), distinct from the transient WAL saturation regime.
    internal const string LatticeQuotaExceeded = "ol.lqe";

    // Per-tree saga write-fence surface. Thrown by the shard-root write path
    // when the tree is write-fenced for the duration of a cross-cluster saga
    // (a restore cutover). A retryable back-pressure signal: the refused
    // mutation was never committed and the caller should retry after the fence
    // lifts (terminal saga decision or the bounded cutover deadline).
    internal const string LatticeWriteFenced = "ol.wfx";

    // Receiver bootstrap read fence (issue #4526). Thrown by a shard root's read
    // surface while a snapshot bootstrap drains into the tree, so no reader can
    // observe a partial import. Retryable: the fence lifts once the drain has
    // applied every snapshot entry.
    internal const string LatticeTreeBootstrapping = "ol.tbf";

    // Single-shape-per-replicated-tree guard. Thrown by the public ILattice
    // write surface when a write would violate the declared replication mode
    // for a tree (a CRDT accessor whose mode differs from the declared mode,
    // or a plain LWW write to a tree declared as a typed CRDT mode). Turns a
    // silent receiver-side dead-letter into an immediate local error.
    internal const string LatticeReplicationModeMismatch = "ol.lrm";

    // Online reshard
    internal const string TreeReshardState = "ol.txs";
    internal const string ReshardPhase = "ol.rxp";

    // Online resize - shadow-forwarding primitive
    internal const string ShadowForwardState = "ol.sfs";
    internal const string ShadowForwardPhase = "ol.sfp";
    internal const string StaleTreeRouting = "ol.str";

    /// <summary>Alias for the refusal a purged physical copy gives an unrouted call (issue #4503).</summary>
    internal const string LatticeTreePurged = "ol.ltp";

    /// <summary>Alias for the refusal of a write while a purge still holds the tree id (issue #5458).</summary>
    internal const string LatticeTreePurgeSettling = "ol.tps";

    // Restore shadow-cutover - retained-previous-tree redirect primitive
    internal const string RetainedRedirectState = "ol.rrs";

    // Range delete
    internal const string RangeDeleteResult = "ol.rdr";
    internal const string LeafDeleteResult = "ol.ldr";
    internal const string ShardRangeDeletePage = "ol.srd";

    /// <summary>Alias for one bounded batch of a shard's range clock probe (issue #4530).</summary>
    internal const string ShardRangeClockPage = "ol.src";

    // Work-bounded shard count batch (issue 1971).
    // Note "ol.scp" is NOT free - Orleans.Lattice.Scaling.ComputePressure owns
    // it, and aliases share one registry across every loaded package.
    internal const string ShardCountPage = "ol.scg";
    internal const string ShardAnyPage = "ol.sap";
    internal const string ShardCountWithMovedAwayPage = "ol.smw";

    // Work-bounded batches for the shard admin and diagnostics chain walks
    // (issue 1972).
    internal const string ShardDiagnosticsPage = "ol.sdp";
    internal const string ShardMaterialiserLagPage = "ol.slp";
    internal const string ShardStorageUsagePage = "ol.sup";
    internal const string ShardProjectionRebuildPage = "ol.spr";

    // Leaf owned-key-range bounds (used to terminate paged range-scan sibling walks)
    internal const string LeafKeyRange = "ol.lkr";

    // Single-round-trip reclaim decision inputs for one leaf (empty-leaf chain reclaim)
    internal const string LeafReclaimProbe = "ol.lrb";
    internal const string LeafRetired = "ol.lrt";

    // Why a predecessor accepted or refused to unlink its successor, so the
    // three distinct declinations stop sharing one misleading log line (#2160).
    internal const string LeafUnlinkOutcome = "ol.luo";

    // Operator-invoked repair of a tree that already holds an orphaned leaf -
    // one spliced into the sibling chain but unreachable by descent (issue 3269).
    internal const string OrphanedLeafDisposition = "ol.old";
    internal const string OrphanedLeafFinding = "ol.olf";
    internal const string OrphanedLeafRepairPage = "ol.olp";
    internal const string OrphanedLeafRepairReport = "ol.olr";

    // Regions an orphaned-leaf pass could not establish a verdict over, so an
    // empty findings list is never mistaken for a clean tree (issue 3301).
    internal const string OrphanedLeafAuditGap = "ol.olg";
    internal const string OrphanedLeafAuditGapReason = "ol.ogr";

    // Conditional bulk write (guard predicate against existing value)
    internal const string ConditionalSetManyResult = "ol.csm";

    // Server-side predicate push-down IR (the allowlisted, wire-stable
    // lowering of a client Expression<Func<T,bool>> evaluated against a
    // value's JSON document view inside the leaf scan).
    internal const string LatticePredicateNode = "ol.pn";
    internal const string LatticePredicateNodeKind = "ol.pnk";
    internal const string LatticeConstant = "ol.pc";
    internal const string LatticeConstantKind = "ol.pck";
    internal const string LatticeComparisonOperator = "ol.pco";
    internal const string LatticeBooleanOperator = "ol.pbo";
    internal const string LatticeStringMethod = "ol.psm";
    internal const string LatticeValueKind = "ol.pvk";

    // Raw-entry bulk load (snapshot TTL preservation)
    internal const string LwwEntry = "ol.lwe";
    internal const string LwwEntryNotes = "ol.len";

    // Retroactive shadow-forward of in-flight prepared mutations.
    // Per-(txid, key) snapshot of a leaf's pending-tx map filtered by
    // migrating virtual slot, replayed into the destination shard at the
    // start of a shard split's BeginShadowWrite phase.
    internal const string PendingMutationSnapshot = "ol.pms";

    // Leaf-chain walk pages: a per-leaf payload plus the right-sibling pointer,
    // read in one grain call instead of two.
    internal const string LeafLiveRawEntriesPage = "ol.lln";
    internal const string LeafPendingMutationsPage = "ol.lpn";
    internal const string LeafChainLink = "ol.lcl";
    internal const string LeafDeltaPage = "ol.ldn";
    internal const string LeafPrevChainLink = "ol.lpl";
    internal const string LeafNarrowResult = "ol.lnr";
    internal const string LeafCompactionPage = "ol.lcn";
    internal const string LeafRangeDeletePage = "ol.lrx";
    internal const string LeafClockPage = "ol.lcq";
    internal const string LeafCountPage = "ol.lct";
    internal const string LeafStatsPage = "ol.lsq";
    internal const string LeafCheckpointPage = "ol.lpc";
    internal const string LeafBaselineFreezePage = "ol.lfp";

    // Atomic multi-key writes
    internal const string AtomicWriteState = "ol.aws";
    internal const string AtomicWritePhase = "ol.awp";
    internal const string AtomicPreValue = "ol.apv";
    internal const string AtomicWriteOutcome = "ol.awo";
    internal const string TxRegistryState = "ol.txr";
    internal const string TxRegistryHighWaterState = "ol.txh";
    internal const string TxRegistryWriteFailed = "ol.txf";
    internal const string TxDecisionGateRefused = "ol.dgx";
    internal const string TxDecisionGateRefusal = "ol.dgk";
    internal const string TxRegistryCaptureGateMode = "ol.dgm";
    internal const string SnapshotDecisionGate = "ol.dgs";
    internal const string LatticeStateWriteFailed = "ol.swf";
    internal const string TxStatus = "ol.txo";
    internal const string TerminalTallyResult = "ol.ttr";
    internal const string SnapshotPin = "ol.sp";
    internal const string TxRegistrySnapshot = "ol.tsn";
    internal const string CrossTreeInFlightObservation = "ol.cio";

    // Cross-tree (multi-tree) atomic writes
    internal const string LatticeTreeBatch = "ol.ltb";
    internal const string CrossTreeAtomicWriteOutcome = "ol.cto";
    internal const string CrossTreeTxState = "ol.cts";
    internal const string CrossTreeTxPhase = "ol.ctp";
    internal const string CrossTreeParticipant = "ol.ctc";
    internal const string CrossTreePrepareVote = "ol.ctv";
    internal const string CrossTreeParkRetry = "ol.ctr";
    internal const string ILatticeCrossTreeTxGrain = "ol.gct";
    // Receiver-side cross-tree visibility barrier.
    internal const string ILatticeCrossTreeReceiverGrain = "ol.gcr";
    internal const string CrossTreeReceiverState = "ol.crs";
    internal const string CrossTreeReceiverTerminal = "ol.crt";
    internal const string CrossTreeReceiverDecision = "ol.crd";
    internal const string ICrossTreeBarrierIndexGrain = "ol.cbi";
    internal const string CrossTreeBarrierIndexState = "ol.cbs";
    internal const string CrossTreeReceiverStatus = "ol.crq";
    internal const string CrossTreeImportRecord = "ol.cir";
    internal const string ICrossTreePurgeFrontierGrain = "ol.cpf";
    internal const string CrossTreePurgeFrontierState = "ol.cps";
    internal const string CrossTreeReceiverTreeFinalize = "ol.crf";
    // Ambient producer-side cross-tree terminal metadata (RequestContext value).
    internal const string CrossTreeTerminalInfo = "ol.cti";
    internal const string CrossTreeMembership = "ol.ctm";

    // Distributed lock / lease (#1608)
    internal const string LockToken = "ol.lkt";
    internal const string LockLease = "ol.lkl";
    internal const string LockAcquireRequest = "ol.lkq";
    internal const string LockStatus = "ol.lku";
    internal const string LatticeLockState = "ol.lkz";
    internal const string LatticeLockConflict = "ol.elc";

    // Generic atomic-action (saga / TCC) coordinator (#1609)
    internal const string AtomicActionStepKind = "ol.aak";
    internal const string AtomicActionEntry = "ol.aae";
    internal const string AtomicActionStep = "ol.aas";
    internal const string AtomicActionPlan = "ol.aap";
    internal const string AtomicActionStatus = "ol.aat";
    internal const string AtomicActionOutcome = "ol.aao";
    internal const string AtomicActionState = "ol.aaz";
    internal const string AtomicActionPhase = "ol.aph";
    internal const string AtomicActionStepStatus = "ol.ast";
    internal const string AtomicActionTreePreImage = "ol.api";
    internal const string AtomicActionTreePreValue = "ol.apw";
    internal const string CompensationFailed = "ol.ecf";
    internal const string AtomicActionHandlerNotRegistered = "ol.ehn";

    // Stateful cursor / iterator
    internal const string LatticeCursorKind = "ol.lck";
    internal const string LatticeCursorSpec = "ol.lcu";
    internal const string LatticeCursorPhase = "ol.lcp";
    internal const string LatticeCursorState = "ol.lcs";
    internal const string LatticeCursorKeysPage = "ol.lkp";
    internal const string LatticeCursorEntriesPage = "ol.lep";
    internal const string LatticeCursorRawEntriesPage = "ol.lrp";
    internal const string LatticeCursorDeleteProgress = "ol.ldp";

    // Zero-observable-writes snapshot cursor: coordinate captured at
    // OpenSnapshot*Async time and persisted on the cursor state;
    // transient per-shard snapshot leaf grain that materialises the
    // projection by replaying the WAL prefix.
    internal const string LatticeSnapshotCoordinate = "ol.lsc";
    internal const string ISnapshotLeafGrain = "ol.slg";

    // Diagnostics
    internal const string TreeDiagnosticReport = "ol.tdr";
    internal const string ShardDiagnosticReport = "ol.sdr";
    internal const string RecentSplit = "ol.rsp";
    internal const string LeafStats = "ol.lst";

    // Per-shard byte-accurate storage usage rollup (leaf-state + snapshot
    // bytes summed across a shard's leaf chain in a single walk).
    internal const string ShardStorageUsage = "ol.ssu";

    // Per-leaf byte footprint published by leaves to the shard root and
    // folded into ShardRootState.LeafStateBytesTotal / SnapshotBytesTotal.
    internal const string LeafByteFootprint = "ol.lbf";

    // Bounded persisted form of a shard root's leaf-access histogram,
    // carried in ShardRootState.LeafAccessModel so leaf-cache pre-warm has a
    // ranking to work from immediately after a silo restart.
    internal const string LeafAccessModelSnapshot = "ol.lam";

    // Storage-usage accounting (byte-accurate retained footprint)
    internal const string TreeStorageUsageReport = "ol.tsu";
    internal const string ClusterStorageUsageReport = "ol.csu";
    internal const string TreeWalUsageReport = "ol.twu";

    // Event stream
    internal const string LatticeTreeEvent = "ol.lte";
    internal const string LatticeTreeEventKind = "ol.ltk";

    // Mutation observer hook
    internal const string LatticeMutation = "ol.mut";
    internal const string MutationKind = "ol.muk";
    internal const string MutationCategory = "ol.muc";
    internal const string LatticeDeltaCarry = "ol.dlc";

    // Typed CRDT delta DTOs - the public on-wire author-delta contract
    // for replicable CRDT primitives. The producer-side accessors emit
    // these directly into WalRecord.Delta; receivers deserialise the
    // matching DTO based on LatticeMergeMode and call MergeDelta on
    // the loaded primitive. Single source of truth for CRDT replication
    // (previously: dual-path with internal CrdtDeltaPayloads + full-state
    // JSON in WalRecord.Value).
    internal const string LwwRegisterDelta = "ol.lwd";
    internal const string OrSetDelta = "ol.osa";
    internal const string OrSetDeltaDot = "ol.osc";
    internal const string PnCounterDelta = "ol.pcd";
    internal const string VersionVectorDelta = "ol.vvd";
    internal const string MvRegisterDelta = "ol.mvg";
    internal const string OrMapDelta = "ol.omd";
    internal const string OrMapDeltaEntry = "ol.omx";
    internal const string OrMapDeltaTombstone = "ol.omt";
    internal const string OrFlagDelta = "ol.ofd";
    internal const string RwFlagDelta = "ol.rwd";
    internal const string GCounterDelta = "ol.gcd";
    internal const string GSetDelta = "ol.gsd";
    internal const string RwSetDelta = "ol.rsd";
    internal const string BoundedRegisterDelta = "ol.mxd";

    // CRDT element-level provenance decoding - the structured member-change
    // events a provenance decoder produces from a CRDT's stored state and/or
    // its author deltas. Serializable because the State API surfaces them to
    // clients.
    internal const string CrdtMemberChange = "ol.cmc";
    internal const string CrdtMemberChangeKind = "ol.cmk";

    // CRDT current-state value projection - a single present member of a CRDT's
    // folded current state (the live-only counterpart to CrdtMemberChange).
    // Serializable because the State API surfaces it to clients.
    internal const string CrdtMemberValue = "ol.cmv";

    // Tag index (associate tags with keys and query by tag). The membership
    // rows live in an ordinary sibling Lattice tree resolved as
    // tag-{indexName}; these aliases cover the public value/report types the
    // tag-index surface returns.
    internal const string TaggedKey = "ol.tgk";
    internal const string TagReconcileReport = "ol.tgr";
    internal const string TagConsistency = "ol.tgc";

    // Tag-index background reconciliation coordinator: persisted cursor state
    // and its phase enum for the per-index digest-gated sweep coordinator.
    internal const string TagIndexReconcileState = "ol.tir";
    internal const string TagIndexReconcilePhase = "ol.tip";

    // Grain interfaces - each must be applied via [Alias(...)] on the
    // interface declaration so the Orleans manifest carries a stable,
    // short wire-format identity independent of CLR type names.
    internal const string ILattice = "ol.gl";
    internal const string ISystemLattice = "ol.gsl";
    internal const string ILatticeRegistry = "ol.glr";
    internal const string ILatticeCursorGrain = "ol.glc";
    internal const string IAtomicWriteGrain = "ol.gaw";
    internal const string IBPlusInternalGrain = "ol.gbi";
    internal const string IBPlusLeafGrain = "ol.gbl";
    internal const string IHotShardMonitorGrain = "ol.ghm";
    internal const string ILeafCacheGrain = "ol.glf";
    internal const string IShardRootGrain = "ol.gsh";
    internal const string ITombstoneCompactionGrain = "ol.gtc";
    internal const string ITreeDeletionGrain = "ol.gtd";
    internal const string ITreeMergeGrain = "ol.gtm";
    internal const string ITreeResizeGrain = "ol.gtr";
    internal const string ITreeShardSplitGrain = "ol.gss";
    internal const string ITreeShardConsolidationGrain = "ol.gcn";
    internal const string IShardHealingOrchestratorGrain = "ol.gho";
    internal const string ITreeSnapshotGrain = "ol.gsn";
    internal const string ITreeReshardGrain = "ol.gtx";
    internal const string ITagIndexReconcileGrain = "ol.gti";
    internal const string ILatticeStats = "ol.gls";
    internal const string ILatticeStorageUsage = "ol.gsu";
    internal const string ILatticeWalUsage = "ol.gwu";

    /// <summary>Alias for the per-tree WAL floor-holder probe grain interface (issue #4195).</summary>
    internal const string ILatticeWalFloorHolderProbe = "ol.gfh";

    /// <summary>Alias for the WAL floor-holder probe's report (issue #4195).</summary>
    internal const string WalFloorHolderProbeReport = "ol.wfh";
    internal const string ILatticeAdmin = "ol.gad";
    internal const string IReplicationApplyGrain = "ol.gra";
    internal const string ILeafReplayCoordinatorGrain = "ol.grc";
    internal const string ITxRegistryGrain = "ol.gxr";
    internal const string ITxRegistryHighWaterGrain = "ol.gxh";
    internal const string ILeafSnapshotStorageGrain = "ol.gsx";
    internal const string ILeafSnapshotSegmentGrain = "ol.gsg";
    internal const string ISnapshotBaselineStorageGrain = "ol.sbs";
    internal const string ILatticeQueueGrain = "ol.glq";
    internal const string IClusterSplitConcurrencyGrain = "ol.gcs";
    internal const string ILatticeLockGrain = "ol.glk";
    internal const string IAtomicActionGrain = "ol.gaa";

    // Cluster-internal FIFO queue (ILatticeQueue<T>) grain wire-return shape:
    // a single parked entry's monotonic id plus its opaque serialized payload.
    internal const string LatticeQueueByteEntry = "ol.qbe";

    // Replication apply DTO (batch path)
    internal const string ApplyMergeItem = "ol.ami";

    // Replication apply DTO (typed-CRDT delta batch path)
    internal const string ApplyCrdtDeltaItem = "ol.acd";

    // Leaf-projection replay coordinator slice DTO
    internal const string CommitLogSliceEntry = "ol.cls";

    // Leaf projection digest (cross-silo determinism check)
    internal const string LeafProjectionDigest = "ol.lpd";

    // Per-child digest snapshot folded into an internal node's
    // SubtreeProjectionHash (chained-internal-fold value type carried
    // by IBPlusInternalGrain.OnChildDigestPublishedAsync).
    internal const string ChildDigestSnapshot = "ol.cds";

    // Read-only structural topology node surfaced by
    // IShardRootGrain.GetTopologySnapshotAsync / IBPlusInternalGrain.GetTopologyAsync.
    // Reconstructed from already-pushed-up per-child digest snapshots so the
    // shard root can answer a topology query without fanning out to leaves.
    internal const string ShardTopologyNode = "ol.stn";

    // Read-only shard-root node reference (root grain id + leaf flag)
    // surfaced by IShardRootGrain.GetRootNodeRefAsync for anti-entropy
    // drift-localisation traversal that descends the internal-node tree.
    internal const string ShardRootNodeRef = "ol.snr";

    // Batched leaf-split sibling-initialization payload. Collapses the
    // five separate gated metadata-setter RPCs the donor used to issue
    // against a freshly-created sibling (tree id, shard index, key
    // range, next/prev sibling pointers) into one
    // IBPlusLeafGrain.InitializeSiblingAsync round-trip.
    internal const string SiblingInitialization = "ol.sib";

    // Write-ahead-log durability seam (consumed by the replication
    // package today; foreground commit-log adapter tomorrow)
    internal const string WalEntry = "ol.we";

    // Read-path memory-pressure surface. Raised by a WAL storage provider
    // when even a single-entry page cannot be materialised, so a replay
    // can tell "this machine cannot afford the read right now" from a
    // corrupt log and bank its progress instead of unwinding (issue 2742).
    // Crosses the ILeafReplayCoordinatorGrain boundary, so it is
    // serializable rather than a bare OutOfMemoryException.
    internal const string WalReadUnderPressure = "ol.wrp";

    // Activation-time counterpart of the above. Raised when a leaf cannot
    // materialise its persisted snapshot within the available heap, so the
    // activation is declined rather than escalated into the whole-window
    // replay that allocates more than the load which just failed
    // (issue 2765). Crosses the activation boundary, so it is serializable
    // rather than a bare OutOfMemoryException.
    internal const string LeafSnapshotUnaffordable = "ol.lsu";

    // Raised when a leaf's snapshot could not be loaded, so its WAL replay
    // fails closed instead of rebuilding from a log whose prefix may survive
    // only in that snapshot (issue 4450). Fails the replay barrier, which
    // re-arms on the next touch, and crosses the grain boundary to the data
    // operation that awaited it.
    internal const string LeafSnapshotUnavailable = "ol.lsv";

    // What a starvation drive achieved on one leaf, returned to the WAL GC
    // blocked-leaf sweep (issue 2692 Half B). Crosses the IBPlusLeafGrain
    // boundary. An enum rather than a bool because "drove and lifted the pin",
    // "drove and lifted nothing", and "refused for memory pressure" call for
    // three different responses, and the sweep it replaced could not tell any
    // of them apart.
    internal const string LeafStarvationDriveOutcome = "ol.sdo";

    // WAL saturation back-pressure surface (push + poll + await
    // shapes exposed to callers driving offered load into ILattice;
    // see IWalSaturationSignal / IWalSaturationObserver).
    internal const string WalSaturationState = "ol.wss";
    internal const string WalSaturationStateChange = "ol.wsc";
    internal const string WalSaturationCause = "ol.wsu";

    // Tree-alias control-plane surface: the change payload the registry
    // fires on an effective physical-identity swap (see ITreeAliasObserver),
    // driving the replication shipper's event-driven rebind.
    internal const string TreeAliasChange = "ol.tac";

    // WAL grain & wire-record surface (ship-time envelope and per-shard
    // sequenced storage shape). Originally declared with the legacy
    // <c>olr.</c> prefix from the replication package; preserved
    // verbatim here after the WAL adapter move so the Orleans manifest
    // wire format stays compatible with rolling-upgrade peers that
    // were registered against the old assembly. The former
    // <c>WalOp</c> enum (alias <c>olr.ro</c>) was collapsed into the
    // core <see cref="Orleans.Lattice.MutationKind"/> enum during the
    // WAL-to-core move; that alias slot is therefore intentionally
    // retired and not reused.
    internal const string WalRecord = "olr.re";
    internal const string LatticeMergeMode = "olr.rm";
    internal const string IWalShardGrain = "olr.gw";
    internal const string WalShardSequencedEntry = "olr.we";
    internal const string WalShardPage = "olr.wp";
    internal const string WalShardShippingEntry = "olr.ws";
    internal const string WalShardShippingPage = "olr.wg";

    // Ownership filter a WAL replay read pushes down to storage (issue #3565):
    // a key range plus an optional owned-virtual-slot bitmap.
    internal const string WalKeyFilter = "ol.wkf";

    // Per-tree pinned WAL placement + ILatticeAdmin managed-move surface.
    // The pin is durable registry state; the move DTOs are the public
    // admin contract for auditing and relocating a partition's log between
    // storage backends registered in the IWalStorageProviderCatalog.
    internal const string WalPlacementPin = "ol.wpp";
    internal const string WalPlacement = "ol.wpl";
    internal const string WalPlacementAudit = "ol.wpa";
    internal const string WalPartitionPlacement = "ol.wpe";
    internal const string WalMovePlan = "ol.wmp";
    internal const string WalMoveReceipt = "ol.wmr";
    internal const string WalMoveBatchPlan = "ol.wbp";
    internal const string WalMoveBatchReceipt = "ol.wbr";
    internal const string WalMoveOptions = "ol.wmo";
    internal const string WalMoveOutcome = "ol.wmc";
    internal const string WalMoveQuiesceResult = "ol.wqr";
    // Durable WAL move fence held in the placement pin (issue #4525).
    internal const string WalMoveFence = "ol.wmf";
    internal const string LatticeWalProviderMissing = "ol.wpm";
    internal const string LatticeWalQuiescing = "ol.wqx";

    // Durable leaf-materialiser WAL pin: the per-tree grain that persists
    // each leaf's checkpoint frontier so the WAL GC never trims past a
    // leaf's durable checkpoint after a full silo/cluster restart wipes the
    // in-memory cursor registry.
    internal const string IWalMaterialiserPinGrain = "ol.wpi";
    internal const string WalMaterialiserPinState = "ol.wps";
    internal const string WalMaterialiserPinReport = "ol.wpr";
    internal const string WalMaterialiserPinToken = "ol.wpt";

    // Cluster-wide WAL GC orphan-pin sweep coordinator (#5097): one sweep per
    // tree per interval instead of one per silo.
    internal const string IWalOrphanPinSweepGrain = "ol.wos";
    internal const string WalOrphanPinSweepOutcome = "ol.woo";

    // Decision-purge hold (#4533, #4534): a per-tree record of replication
    // consumers that need every saga decision kept, which suspends the
    // transaction registry's decision purges until each removes its hold.
    internal const string IWalPurgeHoldGrain = "ol.wph";
    internal const string WalPurgeHoldState = "ol.whs";
    internal const string WalPurgeHold = "ol.whh";

    // Materialised views (Phase 1): the projected-write value type and its
    // effect-kind enum are the core serializable surface; the view
    // maintainer's durable checkpoint state lives in the replication package
    // (see ReplicationTypeAliases).
    internal const string ViewWrite = "ol.vw";
    internal const string ViewWriteKind = "ol.vwk";

    // Materialised views (Phase 3): the aggregation contribution value type and
    // its discriminator enums. Aggregation projections are services (never
    // serialized), but the contribution value carries serializer metadata for
    // forward compatibility and convention parity with ViewWrite.
    internal const string AggregationKind = "ol.agk";
    internal const string AggregationContribution = "ol.agc";
    internal const string AggregationContributionKind = "ol.ack";

    // Durable per-key history (an opt-in accumulative materialised view): the
    // per-revision row stored as the view entry value, its kind discriminator,
    // the LWW value-retention mode, and the effective retention policy surfaced
    // by the public getter. The row is serializable because the read path and
    // the State API decode it; the mode/settings types are serializable because
    // they cross the public ILattice setter/getter surface.
    internal const string HistoryRow = "ol.hir";
    internal const string HistoryRowKind = "ol.hik";
    internal const string HistoryRetentionMode = "ol.hrm";
    internal const string HistoryRetentionSettings = "ol.hrs";

    // History read path: the per-key revision-timeline read returns a paged set of
    // revision records (one per stored history row, or per retained write-ahead-log
    // mutation on the fallback path), tagged with the substrate that produced them.
    internal const string EntryRevision = "ol.erv";
    internal const string EntryHistoryPage = "ol.ehp";
    internal const string EntryHistorySource = "ol.ehs";

    // Materialised views (Phase 5): the order-independent content fingerprint a
    // view's drift digest / ReconcileAsync compares between the live view and a
    // fresh source re-projection.
    internal const string ViewDigest = "ol.vdg";
    // Materialised views: the view maintainer grain interface and its durable
    // per-view checkpoint state; plus the view-side cross-tree coordinator grain
    // that rendezvouses every participating view's ready slice and flips them
    // jointly, its durable decision state, and the per-call readiness / decision
    // / slice DTOs. Values keep the "olr.v*" wire form they were introduced with.

    /// <summary>Alias for the view maintainer grain interface.</summary>
    internal const string IViewMaintainerGrain = "olr.vm";

    /// <summary>Alias for the view maintainer's combined lag and active-tree status read.</summary>
    internal const string ViewMaintainerStatus = "ol.vms";

    /// <summary>Alias for the view maintainer's durable checkpoint state.</summary>
    internal const string ViewCheckpointState = "olr.vc";

    /// <summary>Alias for the view-side cross-tree coordinator grain interface.</summary>
    internal const string IViewCrossTreeCoordinatorGrain = "olr.vx";

    /// <summary>Alias for the view-side cross-tree coordinator's durable decision state.</summary>
    internal const string ViewCrossTreeCoordinatorState = "olr.vs";

    /// <summary>Alias for one participating view's cross-tree readiness registration.</summary>
    internal const string ViewCrossTreeReadiness = "olr.vr";

    /// <summary>Alias for the cross-tree coordinator's per-registration decision.</summary>
    internal const string ViewCrossTreeDecision = "olr.vd";

    /// <summary>Alias for one participating view's recorded ready slice.</summary>
    internal const string ViewCrossTreeSlice = "olr.vl";
    internal const string ViewCrossTreeRepairHold = "ol.vrh";
    internal const string IViewJointRepairCapable = "ol.jrc";

    /// <summary>Alias for the durable runtime-view registry grain interface.</summary>
    internal const string IViewRegistryGrain = "ol.vrg";

    /// <summary>Alias for one durable runtime-view registration record.</summary>
    internal const string RuntimeViewRegistration = "ol.vrr";

    /// <summary>Alias for the durable runtime-view registry's persisted state.</summary>
    internal const string ViewRegistryState = "ol.vrs";

    /// <summary>
    /// Alias for one durably recorded piece of unresolved leaf replay work
    /// (an unresolved saga prepare or an undrained deferred terminal) that the
    /// incremental flush ceiling has advanced past. See issue #2165.
    /// </summary>
    internal const string UnresolvedReplayWorkEntry = "ol.urw";

    /// <summary>
    /// Alias for the position a leaf snapshot names when its coverage passes a
    /// recorded entry whose effect its rows do not hold. See issue #6964.
    /// </summary>
    internal const string UnappliedReplayRecord = "ol.urr";

    /// <summary>
    /// Alias for one leaf's durable record of the keys a saga's terminal settled
    /// on it (issue #4545).
    /// </summary>
    internal const string AppliedTerminalWitness = "ol.atw";

    /// <summary>Alias for a leaf's applied-terminal witness sidecar grain interface (issue #4545).</summary>
    internal const string ILeafTerminalWitnessGrain = "ol.gtw";

    /// <summary>Alias for a leaf's applied-terminal witness sidecar state (issue #4545).</summary>
    internal const string LeafTerminalWitnessState = "ol.ltw";

    /// <summary>Alias for a leaf's row-record sidecar grain interface (issue #4654).</summary>
    internal const string ILeafRowRecordGrain = "ol.grr";

    /// <summary>Alias for a leaf's row-record sidecar state (issue #4654).</summary>
    internal const string LeafRowRecordState = "ol.lrr";

    /// <summary>Alias for the fault a leaf whose state row was lost fails closed with (issue #4654).</summary>
    internal const string LeafStateRowLost = "ol.lsl";
    /// <summary>Alias for the coordinated-operation grain interface.</summary>
    internal const string ILatticeOperationGrain = "ol.opg";

    /// <summary>Alias for the coordinated-operation record.</summary>
    internal const string LatticeOperationRecord = "ol.opr";

    /// <summary>Alias for a coordinated-operation progress report.</summary>
    internal const string LatticeOperationProgressReport = "ol.opp";

    /// <summary>Alias for a coordinated-operation completion.</summary>
    internal const string LatticeOperationCompletion = "ol.opc";

    /// <summary>Alias for a coordinated-operation begin request.</summary>
    internal const string LatticeOperationBeginRequest = "ol.opb";

    /// <summary>Alias for a coordinated-operation begin result.</summary>
    internal const string LatticeOperationBeginResult = "ol.opn";

    /// <summary>Alias for the coordinated-operation grain state.</summary>
    internal const string LatticeOperationGrainState = "ol.ops";

    /// <summary>Alias for the coordinated-operation index grain interface.</summary>
    internal const string ILatticeOperationIndexGrain = "ol.oig";

    /// <summary>Alias for the coordinated-operation index state.</summary>
    internal const string LatticeOperationIndexState = "ol.ois";

    /// <summary>Alias for one coordinated-operation index entry.</summary>
    internal const string LatticeOperationIndexEntry = "ol.oie";

    /// <summary>Alias for one page of the coordinated-operation index.</summary>
    internal const string LatticeOperationIndexPage = "ol.oip";

    /// <summary>Alias for the ticket a tracked grain call relays progress through.</summary>
    internal const string LatticeOperationTicket = "ol.opt";

    /// <summary>Alias for the admin grain's tracked (operation-relayed) surface.</summary>
    internal const string ILatticeAdminTrackedGrain = "ol.atg";

    /// <summary>Alias for the admin grain's background-poll surface (epic #6907, item #6915).</summary>
    internal const string ILatticeAdminPollingGrain = "ol.apg";

    // Grain-storage fencing probe
    internal const string GrainStorageFencingProbeState = "ol.gfp";

    // Offset-reading WAL consumers (issue #4579)

    /// <summary>Alias for the offset-reading WAL consumer grain interface.</summary>
    internal const string IWalOffsetConsumer = "ol.wci";

    /// <summary>Alias for the per-tree offset-reading WAL consumer registry grain interface.</summary>
    internal const string IWalOffsetConsumerRegistryGrain = "ol.wcg";

    /// <summary>Alias for the offset-reading WAL consumer registry state.</summary>
    internal const string WalOffsetConsumerRegistryState = "ol.wcs";

    /// <summary>Alias for the copy-log hold grain interface (#5471), which holds a physical copy's WAL while it is built.</summary>
    internal const string IWalCopyLogHoldGrain = "ol.wlg";

    /// <summary>Alias for the copy-log hold state.</summary>
    internal const string WalCopyLogHoldState = "ol.wls";

    /// <summary>
    /// Alias for the WAL trim watermark capability marker grain interface, which a
    /// silo hosts when its WAL providers persist the trim watermark (issue #4621).
    /// </summary>
    internal const string IWalTrimWatermarkSupportGrain = "ol.wtw";

    // Producer clock floor (issue #4586). A replicated tree's WAL partition
    // refuses a fresh local write stamped below its durable, published floor,
    // so a shipper's low watermark is downward-closed.

    /// <summary>Alias for the public idempotency-key-expired refusal.</summary>
    internal const string LatticeIdempotencyKeyExpired = "ol.ike";

    /// <summary>Alias for the WAL partition's below-floor refusal.</summary>
    internal const string WalStampBelowFloorException = "ol.wsf";

    /// <summary>Alias for a WAL partition's durable clock-floor state.</summary>
    internal const string WalShardFloorState = "ol.wfs";

    /// <summary>Alias for the clock-floor capability marker grain interface.</summary>
    internal const string IWalClockFloorCapable = "ol.wfc";

    // Restored-copy receive fence (issue #4593)

    /// <summary>Alias for the per-physical-copy receive fence grain interface.</summary>
    internal const string ICopyReceiveFenceGrain = "ol.qfg";

    /// <summary>Alias for the per-physical-copy receive fence state.</summary>
    internal const string CopyReceiveFenceState = "ol.qfs";

    /// <summary>Alias for the closed-copy replication apply refusal.</summary>
    internal const string CopyReceiveFenced = "ol.qfx";

    /// <summary>Alias for the stale replication floor-admission refusal (issue #4549).</summary>
    internal const string ReplicationFloorAdmissionStale = "ol.rae";

    /// <summary>Alias for the per-physical-copy receive fence status.</summary>
    internal const string CopyReceiveFenceStatus = "ol.qft";

    /// <summary>Alias for the outcome of a replication version-conditioned set (issue #5265).</summary>
    internal const string ReplicationConditionalSetOutcome = "ol.rco";

    /// <summary>Alias for the transient alias-reservation refusal (issue #5750).</summary>
    internal const string LatticeAliasOperationInProgress = "ol.aop";

    // WAL append epoch fencing (epic #5605, member 1).

    /// <summary>Alias for a leaf's durable append epoch row.</summary>
    internal const string LeafAppendEpochState = "ol.xfl";

    /// <summary>Alias for a WAL partition's durable epoch entry for one leaf.</summary>
    internal const string WalAppendEpochEntryState = "ol.xfe";

    /// <summary>Alias for a WAL partition's durable retired-epoch floor.</summary>
    internal const string WalAppendEpochFloorState = "ol.xff";

    /// <summary>
    /// Alias for a WAL partition's durable routing-generation table, a slot per initiator
    /// (#5987). It replaced the per-initiator entry row and its alias <c>ol.xfg</c> before
    /// either was released: no build that shipped ever wrote or read them.
    /// </summary>
    internal const string WalRoutingGenerationsState = "ol.xft";

    /// <summary>Alias for the fence stamp a stamped WAL append carries.</summary>
    internal const string WalAppendStamp = "ol.xfs";

    /// <summary>Alias for the shard-level initiator a routing generation belongs to.</summary>
    internal const string WalRoutingInitiator = "ol.xfi";

    /// <summary>Alias for the kind of a routing-generation initiator.</summary>
    internal const string WalRoutingInitiatorKind = "ol.xfj";

    /// <summary>Alias for the outcome of a stamped WAL append.</summary>
    internal const string WalAppendFenceOutcome = "ol.xfo";

    /// <summary>Alias for the result of a single stamped WAL append.</summary>
    internal const string WalStampedAppendResult = "ol.xfr";

    /// <summary>Alias for the result of a stamped WAL batch append.</summary>
    internal const string WalStampedBatchResult = "ol.xfb";

    /// <summary>Alias for the result of an epoch or generation claim at a WAL partition.</summary>
    internal const string WalAppendFenceClaimResult = "ol.xfc";

    /// <summary>Alias for the result of an arm at a WAL partition (#5833).</summary>
    internal const string WalAppendFenceArmResult = "ol.xfa";

    /// <summary>Alias for the append-fence capability marker grain interface.</summary>
    internal const string IWalAppendFenceCapable = "ol.xfk";

    /// <summary>Alias for the pre-arm stamp class capability marker grain interface (#5833).</summary>
    internal const string IWalAppendFencePreArmCapable = "ol.xfp";
    internal const string IRoutedIncarnationCapable = "ol.xri";

    /// <summary>Alias for a leaf's answer to a saga's prepared batch write (#6900).</summary>
    internal const string PreparedSetManyResult = "ol.psr";

    /// <summary>Alias for the routing tier's report of a saga's prepare stamps (#6900).</summary>
    internal const string PreparedDispatchReport = "ol.pdr";

    /// <summary>Alias for the routing tier's prepared-dispatch grain interface (#6900).</summary>
    internal const string ILatticePreparedDispatchGrain = "ol.lpx";

    /// <summary>Alias for a page of a WAL partition's append-epoch directory (#5634).</summary>
    internal const string WalAppendEpochDirectoryPageState = "ol.xfd";

    /// <summary>Alias for a tree's append-fence sweep claim row (#5634).</summary>
    internal const string WalAppendFenceSweepState = "ol.xfw";

    /// <summary>Alias for one caller's part of a merged WAL dispatch (<c>IWalShardGrain.AppendMergedAsync</c>).</summary>
    internal const string WalMergedAppendPart = "ol.wdp";

    /// <summary>Alias for the outcome of one part of a merged WAL dispatch.</summary>
    internal const string WalMergedAppendOutcome = "ol.wdo";

    // Hand-off markers and fences (epic #5605, member 2).

    /// <summary>Alias for one open hand-off on a marker.</summary>
    internal const string HandOffMarkerRange = "ol.xhr";

    /// <summary>Alias for one closed hand-off on a marker, with its fence heads.</summary>
    internal const string HandOffClose = "ol.xhc";

    /// <summary>Alias for a shard root's durable hand-off marker row.</summary>
    internal const string ShardHandOffState = "ol.xhs";

    /// <summary>Alias for a leaf's durable hand-off marker row.</summary>
    internal const string LeafHandOffState = "ol.xhl";

    /// <summary>Alias for the routing part of a stamped WAL append.</summary>
    internal const string WalRoutingStamp = "ol.xhw";

    /// <summary>Alias for the rejection of a write admitted under a re-claimed routing generation.</summary>
    internal const string WalRoutingGenerationStaleException = "ol.xhx";

    /// <summary>Alias for a donor's deferred split close pending in a receiver's marker (#5837).</summary>
    internal const string WalPendingClose = "ol.xpc";

    /// <summary>Alias for a WAL partition's consistent cut for a splitting leaf (#5837).</summary>
    internal const string WalSplitCut = "ol.xsc";

    /// <summary>Alias for <c>Orleans.Lattice.BPlusTree.Grains.WalSkipStep</c> (issue #6166).</summary>
    internal const string WalSkipStep = "ol.xss";

    /// <summary>Alias for one open intent on a tree's range-delete fence.</summary>
    internal const string TreeRangeDeleteIntent = "ol.xhi";

    /// <summary>Alias for a tree's range-delete fence state.</summary>
    internal const string TreeRangeDeleteFenceState = "ol.xhd";

    /// <summary>Alias for <c>SealedSlotDeletes</c>.</summary>
    internal const string SealedSlotDeletes = "ol.xhm";

    /// <summary>Alias for <c>TreeRangeDeleteWindow</c>.</summary>
    internal const string TreeRangeDeleteWindow = "ol.xhv";

    /// <summary>Alias for the tree range-delete fence grain interface.</summary>
    internal const string ITreeRangeDeleteFenceGrain = "ol.xhg";

    /// <summary>Alias for what a fenced range-delete walk carries to a shard root.</summary>
    internal const string RangeDeleteFenceTicket = "ol.xht";

    /// <summary>Alias for a tree id's routing-generation floor, written when a purge retires its fence rows (#5668).</summary>
    internal const string TreeRoutingFloorState = "ol.xrf";

    // The live checkpoint advance (epic #5605, member 4).

    /// <summary>Alias for a shard root's answer to a leaf's live-advance read.</summary>
    internal const string LeafLiveAdvanceView = "ol.xlv";

    /// <summary>Alias for a shard root's answer to whether a bulk operation is running or completed (#5812).</summary>
    internal const string BulkOperationStatus = "ol.xbs";

    /// <summary>Alias for a shard root's three-valued answer to whether descent reaches a leaf (#5876).</summary>
    internal const string DescentVerdict = "ol.xdv";

    /// <summary>Alias for a shard root's answer to where it passes a batch's slots (#6991).</summary>
    internal const string SplitForwardReport = "ol.xsf";

    /// <summary>Alias for a shard root's answer to a commit that carries values (#6991).</summary>
    internal const string TxTerminalAnswer = "ol.xta";

    /// <summary>Alias for what a leaf knew of open batches when it stamped a delete (#7006).</summary>
    internal const string DeleteScope = "ol.xds";

    /// <summary>Alias for a batch that was undecided elsewhere when its key moved to a leaf (#7010).</summary>
    internal const string BatchOpenElsewhere = "ol.xbo";

    /// <summary>Alias for a batch's change that a leaf snapshot's rows hold and whose prepare it does not claim (#7044).</summary>
    internal const string SettledChangeInRow = "ol.xsr";

    /// <summary>Alias for the order by which a batch's value replaces the changes of others (#7131).</summary>
    internal const string BatchValueOrder = "ol.xvo";

    /// <summary>Alias for the stamps beside its own that few records of the log carry (#7131).</summary>
    internal const string OtherStamps = "ol.xos";

    /// <summary>Alias for <see cref="Orleans.Lattice.BPlusTree.State.RowBelowOpenDelete"/>.</summary>
    internal const string RowBelowOpenDelete = "ol.rbd";
}
