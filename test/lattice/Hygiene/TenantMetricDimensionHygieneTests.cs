using System.Text.RegularExpressions;
using Orleans.Lattice.Testing.Hygiene;

namespace Orleans.Lattice.Tests.Hygiene;

/// <summary>
/// Repository-wide gate for the derived <c>tenant</c> metric dimension. Asserts
/// that every metric emission site in every package carries the dimension, and
/// pins the set of instruments that carry the constant platform sentinel - the
/// documented "unscopable" list of series that are not attributable to any one
/// tenant.
/// </summary>
/// <remarks>
/// <para>
/// The dimension is <b>always emitted</b>, on tenancy-on and tenancy-off clusters
/// alike, so a dashboard panel or a named telemetry query is byte-identical in
/// both deployment modes. That guarantee only holds if no emission site is ever
/// added without the label, which is what this gate enforces - the same shape as
/// the em-dash, mojibake, and integration-category hygiene gates.
/// </para>
/// <para>
/// Every assertion here is a deterministic file scan: nothing depends on timing,
/// ordering, or a running cluster.
/// </para>
/// </remarks>
[TestFixture]
public sealed class TenantMetricDimensionHygieneTests
{
    /// <summary>
    /// Emission sites that pass a pre-built tag collection (an array, a
    /// <c>TagList</c>, or a <c>List</c>) rather than inline tags. The dimension is
    /// wired in where the collection is built, once, instead of at each call - so
    /// the call itself legitimately names no tenant tag.
    /// <para>
    /// Each entry records where the collection is built and how it classifies, and
    /// <see cref="Every_pre_built_tag_collection_is_wired_to_the_tenant_dimension"/>
    /// proves the owning file really does wire the dimension.
    /// </para>
    /// </summary>
    private static readonly (string File, string TagExpression, bool PlatformSentinel)[] PreBuiltTagCollections =
    [
        // (tree, shard, tenant) built once per activation.
        ("src/lattice/BPlusTree/Grains/ShardRootGrain.Hotness.cs", "GetMetricTags()", false),
        ("src/lattice/BPlusTree/Grains/ShardRootGrain.Hotness.cs", "tags", false),
        // (tree, shard, tenant) built per emission. Both sites are cold - the
        // throttled leaf-access model flush and the once-per-activation
        // leaf-cache pre-warm - so they build their own array rather than
        // sharing the hot path's activation cache.
        ("src/lattice/BPlusTree/Grains/ShardRootGrain.LeafAccessTracking.cs", "LeafAccessMetricTags()", false),
        ("src/lattice/BPlusTree/Grains/ShardRootGrain.LeafAccessTracking.cs", "tags", false),
        // (kind, tree, tenant) built per emission on the coordinator phase-tick
        // failure counter. Built per call rather than cached because the tree id is
        // a derived-class hook that may only become resolvable after activation.
        ("src/lattice/BPlusTree/Grains/CoordinatorGrain.cs", "PhaseTickFailureTags()", false),
        // (tree, shard, tenant) built once per replay.
        ("src/lattice/BPlusTree/Grains/SnapshotLeafGrain.cs", "tags", false),
        // (tree, state, previous_state, tenant [, partition][, shard]) built per transition.
        ("src/lattice/BPlusTree/Grains/WalSaturationSampler.cs", "tags.ToArray()", false),
        // (operation, tree, tenant, ...) TagList built once per authorization decision.
        ("src/lattice.auth/LatticeAuthDecisionObserver.cs", "tags", false),
        // (tree[, shard], tenant) built once per buffer.
        ("src/lattice.replication/CausalApplyBuffer.cs", "_treeTags", false),
        ("src/lattice.replication/CausalApplyBuffer.cs", "_treeShardTags", false),
        // A tag index spans every tree it covers, so a sweep is a multi-tree
        // aggregate and carries the platform sentinel.
        ("src/lattice/BPlusTree/Grains/TagIndexReconcileGrain.cs", "indexTags", true),
        ("src/lattice/BPlusTree/Grains/TagIndexReconcileGrain.cs", "outcomeTags", true),
        // A grain index's backfill gauges are a cluster-local, multi-grain
        // aggregate in the reserved __grainindex/ namespace, so the pre-built
        // measurement tag array carries the platform sentinel.
        ("src/lattice.grainindex/Observability/GrainIndexBackfillProgressRegistry.cs", "sample.Tags", true),
        // Registry CreateMetricTags caches per-plane labels on the handle. Repositories
        // share the vector tree, so these are platform observations, not tenant traffic.
        ("src/lattice.api.mcp.repocontext/Retrieval/RepoContextAnnIndexRegistry.cs", "handle.HeldVectorTags", true),
        ("src/lattice.api.mcp.repocontext/Retrieval/RepoContextAnnIndexRegistry.cs", "handle.ExpectedVectorTags", true),
        ("src/lattice.api.mcp.repocontext/Retrieval/RepoContextAnnIndexRegistry.cs", "entry.Value.PartitionTags", true),
        // Per-tenant snapshot measurements: the tenancy meter's own tenant tag.
        ("src/lattice.tenancy/TenantObservabilityGaugeSnapshot.cs", "tags", false),
    ];

    /// <summary>
    /// The documented unscopable list: instruments whose every emission site
    /// carries the constant platform sentinel because the measurement is not
    /// attributable to a single tenant. They still emit the dimension (so one
    /// query shape works everywhere), they just never name a tenant.
    /// </summary>
    /// <remarks>
    /// Grouped by why they are unscopable:
    /// <list type="bullet">
    ///   <item><b>Cross-tree by construction</b> - a cross-tree saga, atomic
    ///   action, backup scope, restore, or tag-index sweep spans an
    ///   operator-chosen set of trees that may belong to different tenants, so no
    ///   single tenant owns the measurement.</item>
    ///   <item><b>Cluster-level</b> - membership resolution and directory search,
    ///   auth snapshot gauges, autoscaler signals, compression-dictionary
    ///   training, and the tenant-count aggregate are properties of the cluster,
    ///   not of any tenant's traffic.</item>
    ///   <item><b>Grain-index infrastructure</b> - a grain index is declared per
    ///   grain type and materialises into its own cluster-local tree in the
    ///   reserved <c>__grainindex/</c> namespace, spanning every grain of that
    ///   type, so its enrolment, entry, write-failure, projection, and backfill
    ///   series are a property of a grain type's cluster-wide index rather than
    ///   of any one tenant's traffic.</item>
    ///   <item><b>Named-lock and transport</b> - a distributed lock is keyed by a
    ///   caller-chosen name, and an insecure-channel warning is keyed by peer and
    ///   transport; neither carries a tree.</item>
    ///   <item><b>Platform tooling</b> - the repository-context MCP surface meters
    ///   its own usage, its own retrieval readiness, which plane its retrieval
    ///   was served from, and which arm of an indexing pass faulted, all of which
    ///   are properties of the operator-facing host process rather than of any
    ///   tenant's traffic. The MCP host's own rate of client-error tool calls is
    ///   the same kind of self-metering.</item>
    ///   <item><b>Grain-call observation</b> - the outstanding-call depth and
    ///   call duration recorded per target grain type describe contention on a
    ///   shared activation and on this silo's scheduler. The quantity is the
    ///   aggregate arrival process against one activation, which no single
    ///   tenant owns; the filter additionally observes grain types outside the
    ///   lattice, for which no tree - and therefore no tenant - is derivable at
    ///   all. Deriving a tenant from the target grain key would attribute a
    ///   shared queue to whichever tenant's call happened to arrive last, which
    ///   is not a fact about that tenant. A tenant-scoped consumer asking
    ///   whether its own tree is slow is served by the tree-tagged data-plane
    ///   instruments instead.</item>
    /// </list>
    /// Adding an instrument here is a deliberate, reviewable act: it declares the
    /// series invisible to every tenant-scoped telemetry query.
    /// </remarks>
    private static readonly string[] PlatformSentinelInstruments =
    [
        "AdminAuditWriteFailures",
        "ApplyParallelRuns",
        "AtomicActionCompleted",
        "AtomicActionDuration",
        "AtomicActionStep",
        "CaptureFailures",
        "CaptureRetries",
        "CompressionDictionaryTrainedBytesIn",
        "CompressionDictionaryTrainedBytesOut",
        "CompressionDictionaryTrainingRuns",
        "CrossTreeAtomicWriteCompleted",
        "CrossTreeAtomicWriteDuration",
        "CrossTreeAtomicWriteParticipants",
        "CrossTreeFenceDrainWaitMilliseconds",
        "CrossTreeFenceDrainedInFlight",
        "CrossTreeFenceRetries",
        "CrossTreeFenceSelections",
        "DirectorySearchDuration",
        "DirectorySearchHits",
        "DirectorySearchMisses",
        "Entries",
        "GrainCallDuration",
        "GrainCallOutstandingDepth",
        "GrainsEnrolled",
        "IncrementalLagAge",
        "IncrementalLagEntries",
        "InsecureChannel",
        "LockAcquireWait",
        "LockAcquired",
        "LockLeaseReclaimed",
        "LockReleased",
        "MerkleWalkAborted",
        "OrphanRowsRemovedCounter",
        "ProjectionDuration",
        "ProviderRetryAttempts",
        "ProviderRetryShortCircuited",
        // Caller-side admission wait on the registry fan-in gate, and the three
        // gate-state histograms beside it. Sentinels for the same reason as the
        // two RegistryCall* instruments they sit beside: the registry is cluster
        // infrastructure addressed by every tree, so a permit count, a queue
        // depth, a batch size, or a wait measured at the gate belongs to no
        // single tenant's work.
        "RegistryAdmissionBatchSize",
        "RegistryAdmissionInFlight",
        "RegistryAdmissionQueueDepth",
        "RegistryAdmissionWait",
        "RegistryCallDuration",
        "RegistryCallInFlight",
        // Caller-side twin of RegistryCallDuration (issue #3088), recorded by the
        // always-on outgoing filter for every registry call this silo dispatches.
        // A sentinel for the same reason: the registry is one activation shared
        // by every tenant's trees, so a caller-observed wait on it - and above
        // all a timeout, which is a property of the singleton's reachability -
        // belongs to no single tenant.
        "RegistryCallerDuration",
        "ResolutionCacheHits",
        "ResolutionCacheMisses",
        "RestoreDuration",
        "RestoreEntriesApplied",
        "RestoreFailures",
        "RetentionBytesReclaimed",
        "RetentionPruned",
        "SagaCompensations",
        "SagaParticipantAborts",
        "SagaParticipantCommits",
        "SagaParticipantVotes",
        "SagaPhaseDuration",
        "SchedulerFailures",
        "SchedulerOverruns",
        "SchedulerSkipped",
        "SnapshotRebuilds",
        "SweepDurationHistogram",
        "SweepsCounter",
        "ToolClientErrors",
        "TreesMismatchedCounter",
        "TreesProbedCounter",
        // orleans.lattice.wal.gc.scheduler.* - the six liveness instruments on the
        // per-silo WAL GC scheduler (issue #3060). The scheduler is ONE hosted
        // BackgroundService per silo, running one loop that sweeps every tree
        // sequentially within a single pass. Whether that loop is alive, where it
        // is parked, how long its pass took, how it terminated, and what its tree
        // enumeration returned are all properties of THE SILO'S SCHEDULER rather
        // than of any tenant: there is exactly one loop, so when it stops it stops
        // for every tenant at the same instant. A tenant tag would partition a
        // series that has one value, and worse, it would attribute a silo-wide
        // stall to whichever tenant's tree happened to be in flight when the loop
        // died, which is not a fact about that tenant. The per-tree work the loop
        // performs is tenant-labelled elsewhere: a consumer asking whether its own
        // tree was collected is served by orleans.lattice.wal.gc.passes and the
        // tree-tagged wal.gc.* family. These six answer the strictly prior
        // question, "is the sweeper running at all", which has no tenant.
        "WalGcSchedulerEnumerations",
        "WalGcSchedulerPassDuration",
        "WalGcSchedulerPassesStarted",
        "WalGcSchedulerTerminations",
        "WalGcSchedulerWait",
        // orleans.lattice.wal.replay.permit_adaptations - memory-adaptive backpressure
        // on the per-silo WAL replay concurrency gate (issue #2781). The gate is a
        // single process-wide SemaphoreSlim shared by every leaf of every tree, so
        // its admitted concurrency is a property of THIS SILO'S HEAP and cannot vary
        // by tenant: the permit a replay is waiting for is the same permit whoever
        // else is waiting. A tenant tag would partition a series that has one value,
        // and worse, it would attribute a shared reduction to whichever tenant's
        // replay happened to fail last - which is not a fact about that tenant. The
        // instrument is also deliberately untagged by tree for the same reason, so a
        // tenant dimension could not be derived here even if one were wanted. A
        // tenant-scoped consumer asking whether its own tree is failing to activate
        // is served by leaf.activation_failures, which is tree-tagged and tenant-
        // labelled.
        // orleans.lattice.wal.gc.pass.reach - the scheduler-wide half of the WAL GC
        // reachability layer (issue #3075). A pass spans the ENTIRE tree registry, so
        // it is not an event that belongs to any one tenant, and two of the exits the
        // layer must cover are the catch arms of the registry enumeration itself -
        // obtaining the tree list is the operation that failed there, so neither a tree
        // id nor the tenant it would resolve to exists at that point, and never can.
        // Deriving a tenant here would mean inventing an attribution rather than
        // reporting one. The per-tree half of the layer, wal.gc.tree.reach, IS
        // tenant-derived exactly like its siblings wal.gc.passes and wal.gc.interval;
        // splitting the two apart is what lets each carry one honest attribution rule
        // instead of one instrument splitting its series across both.
        "WalGcPassReach",
        "WalReplayPermitAdaptations",
        // orleans.lattice.wal.replay.permits_served - the service count of the same
        // process-wide replay gate (issue #3921). Its rate is the gate's service rate,
        // a property of the one semaphore every tree's leaves share, so it has a
        // single value per silo and no tenant; the per-tree cost of a hold is on the
        // tree-tagged, tenant-labelled orleans.lattice.wal.replay.permit_hold.
        "WalReplayPermitsServed",
        // wal.gc.scheduler_backoff / wal.gc.scheduler_consecutive_faults - the
        // SCHEDULER-WIDE backoff level and consecutive-fault streak (issue #3064).
        // Deliberately not tree-tagged, and no tenant is derivable: both describe one
        // silo's WAL GC service loop before it has any tree to speak of. The faulted
        // arm is recorded on a pass whose registry enumeration threw, so the scheduler
        // does not know which trees exist, let alone which tenants own them; the empty
        // arm is recorded on a silo that has none. Deriving a tenant would attribute a
        // silo-wide outage to whichever tenant's tree the scheduler happened to read
        // last, which is not a fact about that tenant. A tenant-scoped consumer asking
        // whether its own tree is being collected is served by wal.gc.passes and
        // wal.gc.interval, both of which are tree-tagged and tenant-labelled.
        "WalGcSchedulerBackoff",
        "WalGcSchedulerConsecutiveFaults",
        "WriteFailures",
        // Estate load shedding (epic #6907) is scoped per storage target - a
        // storage account shared by every tree and tenant on it - so no single
        // tenant owns a transition, a deferral or a deferral age.
        "EstateDeferralAge",
        "EstateDeferredWork",
        "EstateLoadSheddingTransitions",
        // repocontext.retrieval.ann.search - every approximate-plane outcome, tagged by
        // serving state (bootstrapping / exhaustive / approximate). Which plane answered
        // is a property of the HOST PROCESS: one index per repository and embedding
        // space serves every caller, so the state is identical for all of them and a
        // tenant tag would partition a series that cannot vary by tenant. It is on this
        // list for the same reason as _readySeconds and _unavailable, and the whole
        // point of the instrument is that its state tag is the dimension that carries
        // the signal.
        "_annSearches",
        // repocontext.retrieval.exact_gather.faults - the fault class that ended an
        // exact-scan gather, tagged by fault (issue #2749). The exact-scan fallback and
        // the breaker it feeds are per-HOST: one scan budget, one breaker table, one
        // probe schedule, shared by every caller regardless of tenant. A tenant tag
        // would partition a series whose whole purpose is to say whether this process
        // is shedding load, and the fault tag is the dimension that carries the signal.
        "_exactGatherFaults",
        // Exact-gather work and budget decisions share the host-wide vector trees
        // and fallback policy above; no caller tenant owns this aggregate cost.
        "_exactBudget",
        "_exactDuration",
        "_exactGathers",
        "_exactPages",
        "_exactVectors",
        // repocontext.retrieval.duration and repocontext.retrieval.stage.duration -
        // end-to-end and per-stage retrieval latency, tagged by tool, stage, and the
        // retrieval path that answered (issue #2624). Latency here is a property of the
        // HOST PROCESS, not of any tenant: one embedder, one vector plane, and one
        // store of record serve every caller, so the cost of an embed hop or an index
        // scan is identical whoever asked for it. A tenant tag would partition a series
        // that cannot vary by tenant while destroying the one comparison the instrument
        // exists to support - which stage of which path is slow - because the tool,
        // stage, and path dimensions are what carry the signal.
        "_duration",
        "_stageDuration",
        "_callsCounter",
        // repocontext.bootstrap.pass_arm_faults - indexing-pass arm faults, tagged by
        // arm and fault kind. An indexing pass is a single HOST-PROCESS background loop
        // and the repocontext trees it reconciles are process-wide, shared across every
        // registered repository, so which arm faulted is a property of this host rather
        // than of any tenant's traffic. Same reason as _annSweeps. Uniformly the
        // sentinel by necessity as well as by doctrine: a stalled scan names a tree but
        // the other faults name none, and an instrument may not mix the two.
        "_passArmFaults",
        // repocontext.bootstrap.phase_cancelled and
        // repocontext.bootstrap.phase_cancelled.discarded_time - indexing runs
        // cancelled mid-phase and the run time that cancellation discarded, tagged
        // by phase (issue #2705). Same HOST-PROCESS background loop as
        // _passArmFaults above, and unscopable for the same reason: the pass
        // reconciles process-wide repocontext trees shared across every registered
        // repository, so a cancelled run is a property of this host rather than of
        // any tenant's traffic. The phase tag is the dimension that carries the
        // signal, and both series are zero-primed per cancellable phase so a zero
        // is a measured absence of discarded work rather than an instrument that
        // never fired.
        "_phaseCancellations",
        "_phaseCancelledDiscardedMs",
        // repocontext.retrieval.ready_seconds - time from host start to the retrieval
        // plane first serving. Readiness is a property of the HOST PROCESS, not of any
        // tenant's data: the box either can serve semantic retrieval or it cannot, so
        // attributing it to a tenant would be meaningless and would add cardinality for
        // no signal.
        "_readySeconds",
        "_replacedCounter",
        "_responseCounter",
        // repocontext.ann.sweep - approximate-index build sweeps partitioned by
        // outcome. The sweep is a single HOST-PROCESS background loop over every
        // registered repository, not per-tenant work: one iteration covers them all
        // and either completes or throws for all of them together, so a tenant tag
        // would partition a series that cannot vary by tenant. The outcome tag is the
        // dimension that carries the signal.
        "_annSweeps",
        // repocontext.ann.build.corpus - what the approximate-index build coordinator
        // actually read, partitioned by coverage (nonempty / unrestricted / filtered /
        // denied / unknown), and repocontext.ann.build.terminal_denials - builds
        // withheld because the corpus read was refused outright. Both meter the same
        // HOST-PROCESS build loop as _annSweeps and are unscopable for the same reason:
        // one build covers every registered repository at once, and the coverage the
        // read was granted is a property of how this host resolved its own run
        // authority, not of any tenant's traffic. The coverage tag is the dimension
        // that carries the signal, and the nonempty arm is what makes a zero on the
        // denied arm a measured absence rather than a plane that never ran.
        "_corpusCoverage",
        "_terminalDenials",
        // repocontext.ann.build.slice - approximate-index build steps partitioned by
        // what the step achieved (advanced / starved / idle / faulted), issues #2651
        // and #2739. It is the
        // one series on this plane that fires BEFORE a build reaches Ready, which is
        // what makes "the coordinator is stepping and consuming nothing" separable
        // from "the coordinator never stepped"; every other instrument here is
        // terminal, so the whole interval between an armed sweep and Ready was
        // previously dark and those two faults were byte-identical in telemetry.
        // Unscopable for the same reason as _partitioning below rather than as
        // _annSweeps: a step is emitted per PLANE, and a plane is keyed by repository
        // and embedding space, which is not a lattice tenant. Every repository's
        // vectors share one tree (RepoContextTrees.VectorIndex), separated only by
        // key prefix, so LatticeTenantLabel.ForTree would resolve to one constant for
        // every plane on the host - one series, no discrimination - while falsely
        // implying a tenant attribution. The progress tag carries the signal, and all
        // five arms are pre-minted so a zero on the starved arm is a measured absence
        // rather than an arm that never existed.
        "_slices",
        // repocontext.ann.build.slice.items - source items consumed by build
        // slices, on the same plane and unscopable for the same reason as
        // "_slices" above: the approximate index is a platform-owned artefact of
        // one repository's corpus, not of a tenant's data, so a tenant dimension
        // here would imply an attribution the build does not have. It is the
        // denominator that makes vectors-per-slice obtainable from metrics alone,
        // which dividing a cumulative, restart-inherited vector count by a
        // process-scoped slice counter is not.
        "_sliceItems",
        // repocontext.ann.sweep.arming - the sweep's arming calls partitioned by
        // result (armed / deferred / faulted), counted once per REPOSITORY
        // VISITED rather than once per sweep, issue #2751. Unscopable for exactly the
        // same reason as _annSweeps, which it sits beside: it is emitted from the same
        // single host-process background loop, and the repositories it iterates are
        // registered at runtime rather than owned by a tenant. It is a separate
        // instrument from _annSweeps rather than more arms on it because the two
        // partition different populations - sweeps there, repository visits here - so
        // neither decomposes the other. That separation is the point: a sweep that
        // armed one of ten and deferred nine was previously indistinguishable from one
        // that armed ten of ten, and a sweep on which every coordinator deferred was
        // counted as 'empty', indistinguishable from an empty store. All four arms are
        // pre-minted so a zero on the deferred arm is a measured absence.
        "_armingAttempts",
        // repocontext.ann.partitioning - whether each approximate plane holds a
        // trained partitioning, and repocontext.ann.repartition - the outcome of a
        // threshold-crossing training, issue #2706. Both are the sentinel for a
        // DIFFERENT reason from _annSweeps above, and the distinction is worth
        // keeping: these are emitted per PLANE, not from the host-process sweep
        // loop, so "one iteration covers every repository" is not the argument.
        // The argument is that a plane has no tenant to attribute it to. A plane is
        // keyed by repository and embedding space, and a repo-context repository is
        // not a lattice tenant; every repository's vectors live in ONE shared tree
        // (RepoContextTrees.VectorIndex), separated only by key prefix, and
        // CreateStore ignores its repoId and returns that single constant tree. So
        // LatticeTenantLabel.ForTree would resolve to the same constant for every
        // plane on the host - one series, no discrimination - while falsely
        // implying a tenant attribution for a tree that every repository shares.
        // The state and outcome tags are the dimensions that carry the signal.
        "_partitioning",
        "_repartitions",
        // repocontext.ann.index.load - attempts to load the durable approximate
        // index into memory, partitioned by whether the attempt started fresh,
        // resumed progress banked by an earlier faulted attempt, or faulted itself,
        // issue #2953. Sentinel for exactly the reason _partitioning is: this is
        // emitted per PLANE, and a plane has no tenant to attribute it to. The load
        // walks the identifier key map inside RepoContextTrees.VectorIndex, the
        // single shared tree every repository's vectors live in, separated only by
        // key prefix - so LatticeTenantLabel.ForTree would resolve to the same
        // constant for every plane on the host, producing one undiscriminating
        // series while falsely implying a tenant attribution for a shared tree. The
        // outcome tag is the dimension that carries the signal, and all three of its
        // arms are pre-minted so a zero on the resumed arm is a measured absence
        // rather than a missing series.
        "_loads",
        // repocontext.bootstrap.memory_marker_scan - walks of the embedded-memory-key
        // marker range, partitioned by whether the walk exhausted the range in one pass,
        // exhausted it after consuming progress banked by an earlier faulted pass, or
        // banked a page fault to resume from next pass, issue #2071. Sentinel for the
        // same reason as _loads, which it sits beside: the marker range lives in the one
        // shared vector-index tree, so LatticeTenantLabel.ForTree would resolve to the
        // same constant for every repository on the host, yielding a single
        // undiscriminating series that nevertheless reads as a tenant attribution. The
        // outcome tag carries the whole signal, and all three arms are pre-minted so the
        // all-zero reading means the scan was never reached rather than that nothing was
        // registered - a distinction this instrument exists to make.
        "_markerScans",
        // repocontext.bootstrap.coverage_probe - bootstrap coverage resolutions on the
        // three ingestion arms that stand down when the store's read-path access gate
        // prunes their membership probe, partitioned by arm and by outcome, issue #2964.
        // Sentinel for the same reason as _markerScans, which it sits beside: all three
        // probes read the one shared vector-membership tree, so LatticeTenantLabel.ForTree
        // would resolve to the same constant for every repository on the host, yielding a
        // single undiscriminating series that nevertheless reads as a tenant attribution.
        // The arm and outcome tags carry the whole signal, and all nine pairs are
        // pre-minted so that an arm reading zero and an arm being absent are different
        // observations - which is the entire point of an instrument whose subject is a
        // stand-down that is otherwise silent by design.
        "_probes",
        // repocontext.bootstrap.coverage_verdict - what a bootstrap pass concluded about
        // embedding coverage, partitioned by the reason convergence was or was not
        // reached (converged / arm_failure / gap_found / probe_unmeasurable), issue
        // #3340. Sentinel for the same reason as _probes directly above, whose outcomes
        // this verdict is derived from: the pass resolves coverage over the one shared
        // vector-index tree, so LatticeTenantLabel.ForTree would resolve to the same
        // constant for every repository on the host. The reason tag carries the whole
        // signal, and all four arms are pre-minted so that probe_unmeasurable reading
        // zero is a measured absence rather than a series that was never registered -
        // which is the instrument's entire purpose, since a pass that stands the gap
        // scan down because it could not measure coverage is otherwise indistinguishable
        // at the tree from one that stood it down because the corpus is covered.
        "_verdicts",
        // lattice.repocontext.memory.restore - memory-archive restore attempts
        // partitioned by outcome (restored / partial / nothing_to_restore /
        // not_attempted / failed), issue #2641. The restore runs once per HOST PROCESS
        // at startup against the process-wide repo-context memory tree, which is shared
        // across every registered repository: one attempt covers them all and reaches
        // one outcome for all of them together, so a tenant tag would partition a series
        // that cannot vary by tenant. The outcome tag is the dimension that carries the
        // signal, and every arm is pre-minted at zero so that a zero on the partial arm
        // is a measured absence rather than a restore path that never ran - the same
        // reason the nonempty arm exists on _corpusCoverage.
        "_restores",
        // repocontext.bootstrap.symbol_walk - passes of the symbol arm's range walk,
        // partitioned by whether the pass closed a circuit outright, closed one after
        // consuming progress banked by an earlier faulted pass, or banked a page fault
        // to resume from next pass, issue #2953. Sentinel for the same reason as
        // _markerScans: every repository's symbols live in the one shared symbol tree,
        // separated only by key prefix, so LatticeTenantLabel.ForTree would resolve to
        // the same constant for every repository on the host - one undiscriminating
        // series that nevertheless reads as a tenant attribution. The outcome tag
        // carries the whole signal, and all three arms are pre-minted so that a zero on
        // the resumed arm is a measured absence rather than a missing series. That
        // distinction is the instrument's entire purpose: at the tree, a walk that
        // resumed banked progress is byte-identical to one that silently restarted from
        // the head, so without a discriminator the re-drive this instrument exists to
        // observe would be unfalsifiable in the deployment it was found in.
        "_symbolWalks",
        // repocontext.ingest.* - the per-repository ingest and embedding family (files
        // scanned, planned file outcomes, files and symbols embedded, content projected,
        // passes and pass duration by outcome), issue #3151. An indexing pass is the same
        // HOST-PROCESS background loop as _passArmFaults, reconciling process-wide
        // repocontext trees shared by every registered repository, so ingest progress is
        // a property of this host and of the repository being indexed, never of a
        // tenant's traffic. The repository tag carries the discrimination the tenant
        // label cannot: LatticeTenantLabel.ForTree would resolve every repository on the
        // host to the same constant.
        "_files",
        "_filesContentProjected",
        "_filesEmbedded",
        "_filesScanned",
        "_passDuration",
        "_passes",
        "_symbolsEmbedded",
        // repocontext.retrieval.unavailable - vector-plane fault episodes. Same reason:
        // the plane is unavailable for the whole process, not for one tenant.
        "_unavailable",
    ];

    private static IReadOnlyList<MetricEmissionScanner.EmissionSite>? _sites;

    private static IReadOnlyList<MetricEmissionScanner.EmissionSite> Sites =>
        _sites ??= MetricEmissionScanner.Scan(HygieneRepository.FindRepoRoot());

    [Test]
    public void The_scan_finds_the_metric_emission_surface()
    {
        // Guards every other assertion in this fixture from passing vacuously if
        // the scanner ever stops matching.
        Assert.That(Sites, Has.Count.GreaterThan(250));
    }

    [Test]
    public void Every_metric_emission_site_carries_the_tenant_dimension()
    {
        var missing = new List<string>();
        foreach (var site in Sites)
        {
            if (MetricEmissionScanner.TenantDimension.IsMatch(site.Tags))
            {
                continue;
            }

            if (IsPreBuiltCollection(site, out _))
            {
                continue;
            }

            missing.Add($"{site.RelativePath}:{site.Line}  {site.Instrument}(..., {site.Tags})");
        }

        missing.Sort(StringComparer.Ordinal);
        Assert.That(missing, Is.Empty,
            "Every metric instrument must emit the derived 'tenant' dimension so a telemetry query is " +
            "byte-identical on a tenancy-on and a tenancy-off cluster. Pass " +
            "LatticeTenantLabel.ForTree(<treeId>) where the site has a tree, or LatticeTenantLabel.Platform " +
            "where it does not (and add the instrument to PlatformSentinelInstruments). If the site passes a " +
            "pre-built tag collection, wire the dimension where the collection is built and register the site " +
            $"in PreBuiltTagCollections:{Environment.NewLine}  - " +
            string.Join(Environment.NewLine + "  - ", missing));
    }

    [Test]
    public void Every_pre_built_tag_collection_is_wired_to_the_tenant_dimension()
    {
        var repoRoot = HygieneRepository.FindRepoRoot();
        var unwired = new List<string>();

        var registered = PreBuiltTagCollections.DistinctBy(static e => e.File).ToList();

        // Denominator guard, matching the one the sibling scans already carry on
        // `Sites` and on the observable-instrument `registrars`. An empty
        // registry leaves `unwired` empty and passes without opening a file.
        Assert.That(registered, Is.Not.Empty,
            "the pre-built tag collection registry is empty, so the unwired assertion below would pass vacuously");

        foreach (var (file, tagExpression, _) in registered)
        {
            var text = File.ReadAllText(Path.Combine(repoRoot, file));
            if (!MetricEmissionScanner.TenantDimension.IsMatch(text))
            {
                unwired.Add($"{file} (collection '{tagExpression}')");
            }
        }

        Assert.That(unwired, Is.Empty,
            "A file whose emission sites pass a pre-built tag collection must wire the derived tenant " +
            $"dimension where the collection is built:{Environment.NewLine}  - " +
            string.Join(Environment.NewLine + "  - ", unwired));
    }

    [Test]
    public void Every_registered_pre_built_tag_collection_is_still_used()
    {
        var stale = PreBuiltTagCollections
            .Where(entry => !Sites.Any(site =>
                string.Equals(site.RelativePath, entry.File, StringComparison.Ordinal)
                && site.Tags.Contains(entry.TagExpression, StringComparison.Ordinal)))
            .Select(static entry => $"{entry.File} :: {entry.TagExpression}")
            .OrderBy(static s => s, StringComparer.Ordinal)
            .ToList();

        Assert.That(stale, Is.Empty,
            "PreBuiltTagCollections names an emission site that no longer exists; remove the stale entry so " +
            $"the exemption list cannot silently widen:{Environment.NewLine}  - " +
            string.Join(Environment.NewLine + "  - ", stale));
    }

    [Test]
    public void Every_registered_path_is_platform_neutral()
    {
        // The registry is compared ordinally against a scanned repo-relative
        // path. Path.GetRelativePath yields '\' on Windows and '/' elsewhere,
        // so a registry entry written with a backslash matches on a developer
        // machine and matches nothing in Linux CI - every exemption lookup
        // silently becomes a miss, and the failure only ever surfaces on one
        // platform. Pin the separator so that divergence fails everywhere.
        var offenders = PreBuiltTagCollections
            .Select(static entry => entry.File)
            .Where(static file => file.Contains('\\', StringComparison.Ordinal))
            .Distinct(StringComparer.Ordinal)
            .OrderBy(static f => f, StringComparer.Ordinal)
            .ToList();

        Assert.That(
            offenders,
            Is.Empty,
            "A registered path must use '/' so it compares equal on every platform:"
            + $"{Environment.NewLine}  - "
            + string.Join(Environment.NewLine + "  - ", offenders));
    }

    [Test]
    public void The_platform_sentinel_instrument_list_matches_the_source()
    {
        var classified = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);

        foreach (var site in Sites)
        {
            if (site.Instrument == "Measurement")
            {
                continue;
            }

            string kind;
            if (IsPreBuiltCollection(site, out var platformCollection))
            {
                kind = platformCollection ? "platform" : "derived";
            }
            else if (MetricEmissionScanner.DerivedTenant.IsMatch(site.Tags))
            {
                kind = "derived";
            }
            else if (MetricEmissionScanner.PlatformSentinel.IsMatch(site.Tags))
            {
                kind = "platform";
            }
            else
            {
                kind = "none";
            }

            if (!classified.TryGetValue(site.Instrument, out var kinds))
            {
                classified[site.Instrument] = kinds = new HashSet<string>(StringComparer.Ordinal);
            }

            kinds.Add(kind);
        }

        var actual = classified
            .Where(static pair => pair.Value.Count == 1 && pair.Value.Contains("platform"))
            .Select(static pair => pair.Key)
            .OrderBy(static name => name, StringComparer.Ordinal)
            .ToList();

        Assert.That(actual, Is.EqualTo(PlatformSentinelInstruments.OrderBy(static n => n, StringComparer.Ordinal).ToList()),
            "The documented unscopable list must match the source exactly. An instrument that only ever emits " +
            "LatticeTenantLabel.Platform is invisible to every tenant-scoped telemetry query, so adding or " +
            "removing one must be a deliberate edit to PlatformSentinelInstruments.");
    }

    [Test]
    public void No_instrument_mixes_a_derived_tenant_with_the_platform_sentinel()
    {
        var mixed = new List<string>();
        var byInstrument = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);

        foreach (var site in Sites)
        {
            if (site.Instrument == "Measurement" || IsPreBuiltCollection(site, out _))
            {
                continue;
            }

            var kind = MetricEmissionScanner.DerivedTenant.IsMatch(site.Tags) ? "derived"
                : MetricEmissionScanner.PlatformSentinel.IsMatch(site.Tags) ? "platform"
                : "none";

            if (!byInstrument.TryGetValue(site.Instrument, out var kinds))
            {
                byInstrument[site.Instrument] = kinds = new HashSet<string>(StringComparer.Ordinal);
            }

            kinds.Add(kind);
        }

        foreach (var (instrument, kinds) in byInstrument)
        {
            if (kinds.Count > 1)
            {
                mixed.Add($"{instrument}: {string.Join(", ", kinds.OrderBy(static k => k, StringComparer.Ordinal))}");
            }
        }

        mixed.Sort(StringComparer.Ordinal);

        // Denominator guard. `Sites` is guarded by a sibling test, but the
        // denominator here is what survives the two `continue` filters above,
        // which is a narrower set that can collapse on its own (a filter that
        // over-matches would empty `byInstrument` while the sibling stays
        // green). Grouping is the work this test does, so assert it happened.
        Assert.That(byInstrument, Is.Not.Empty,
            "no instrument survived the emission-site filters, so the mixed-attribution assertion below would pass vacuously");
        Assert.That(mixed, Is.Empty,
            "An instrument that sometimes derives a tenant and sometimes reports the platform sentinel splits " +
            "its own series across two attribution rules, so an operator cannot tell an unattributable " +
            $"measurement from a missed one:{Environment.NewLine}  - " +
            string.Join(Environment.NewLine + "  - ", mixed));
    }

    [Test]
    public void Every_observable_instrument_registration_wires_the_tenant_dimension()
    {
        // An observable gauge's measurements come from a callback, not from an
        // argument list, so the emission-site scan above cannot see them. Every
        // file that registers one must therefore reference the dimension, which
        // is what forces its callback to hand back a tagged Measurement<T>
        // instead of a bare scalar.
        var repoRoot = HygieneRepository.FindRepoRoot();
        var registration = new Regex(
            @"Create(?:ObservableGauge|ObservableCounter|ObservableUpDownCounter)\b",
            RegexOptions.Compiled);

        var unwired = new List<string>();
        var registrars = 0;
        foreach (var path in Directory.EnumerateFiles(Path.Combine(repoRoot, "src"), "*.cs", SearchOption.AllDirectories))
        {
            if (HygieneRepository.HasExcludedSegment(path))
            {
                continue;
            }

            var text = File.ReadAllText(path);
            if (!registration.IsMatch(text))
            {
                continue;
            }

            registrars++;
            if (!MetricEmissionScanner.TenantDimension.IsMatch(text))
            {
                unwired.Add(Path.GetRelativePath(repoRoot, path));
            }
        }

        unwired.Sort(StringComparer.Ordinal);
        Assert.That(registrars, Is.GreaterThan(5), "the observable-instrument scan found nothing to check");
        Assert.That(unwired, Is.Empty,
            "A file that registers an observable instrument must emit the derived tenant dimension from its " +
            "observe callback - return LatticeTenantLabel.PlatformMeasurement(value) for a cluster-level gauge, " +
            "or a Measurement<T> carrying LatticeTenantLabel.ForTree(<treeId>) for a tree-scoped one:" +
            $"{Environment.NewLine}  - " + string.Join(Environment.NewLine + "  - ", unwired));
    }

    [Test]
    public void The_detector_flags_an_emission_site_with_no_tenant_dimension()
    {
        // The smoke-detector-battery test for the gate itself: a gate that can no
        // longer see a violation silently passes forever.
        const string violating = "1, new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId)";
        const string compliant = "1, new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId), "
            + "LatticeTenantLabel.ForTree(treeId)";

        Assert.Multiple(() =>
        {
            Assert.That(MetricEmissionScanner.TenantDimension.IsMatch(violating), Is.False);
            Assert.That(MetricEmissionScanner.TenantDimension.IsMatch(compliant), Is.True);
            Assert.That(MetricEmissionScanner.PlatformSentinel.IsMatch("1, LatticeTenantLabel.Platform"), Is.True);
            Assert.That(MetricEmissionScanner.DerivedTenant.IsMatch("1, LatticeTenantLabel.Platform"), Is.False);
        });
    }

    private static bool IsPreBuiltCollection(MetricEmissionScanner.EmissionSite site, out bool platformSentinel)
    {
        foreach (var (file, tagExpression, platform) in PreBuiltTagCollections)
        {
            if (string.Equals(site.RelativePath, file, StringComparison.Ordinal)
                && string.Equals(site.Tags, tagExpression, StringComparison.Ordinal))
            {
                platformSentinel = platform;
                return true;
            }
        }

        platformSentinel = false;
        return false;
    }
}
