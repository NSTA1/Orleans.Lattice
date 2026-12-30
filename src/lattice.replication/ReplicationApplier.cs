using Orleans.Lattice.BPlusTree.Grains;
using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Orleans.Lattice.BPlusTree;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Replication.Grains;

namespace Orleans.Lattice.Replication;

/// <summary>
/// Default <see cref="IReplicationApplier"/> implementation. Resolves
/// the per-origin high-water-mark for the entry's
/// <c>(treeId, originClusterId)</c> pair, filters re-delivery, runs
/// the causal-plus dependency check - parking entries whose
/// declared <see cref="WalRecord.VectorClock"/> is not yet
/// dominated by the local vector clock - and routes the entry through
/// the core library's <see cref="IReplicationApplyGrain"/> seam so
/// the persisted <c>LwwValue&lt;byte[]&gt;</c> carries the remote
/// cluster's HLC and origin id verbatim. The HWM is advanced only
/// after the apply returns successfully; every advance triggers a
/// drain of the per-tree causal-apply buffer so blocked entries
/// whose deps are now satisfied wake up and apply in FIFO order.
/// </summary>
internal sealed partial class ReplicationApplier(
    IGrainFactory grainFactory,
    IOptionsMonitor<LatticeReplicationOptions> options,
    CrdtShapeRegistry? crdtShapes = null,
    ILogger<ReplicationApplier>? logger = null,
    ReplicationPeerStats? peerStats = null,
    ReceiverAppliedContentIndex? appliedContentIndex = null,
    ILatticeReplicationContext? replicationContext = null,
    IReplicationReceiveGate? receiveGate = null,
    IReplicationTenantIsolationGate? tenantIsolationGate = null) : IReplicationApplier
{
    /// <summary>
    /// Optional tenant-isolation gate (issue #1633). When non-<see langword="null"/>
    /// and <see cref="IReplicationTenantIsolationGate.IsActive"/> is
    /// <see langword="true"/> (the tenancy add-on wired a real gate), every inbound
    /// run is classified against the tenant namespace its tree id names: a write for
    /// a non-existent tenant, or for a tenant not resident in this serving region, is
    /// dead-lettered rather than applied, and never auto-creates a tenant. The gate
    /// enforces the isolation boundary only - it never gates on quota, because a
    /// replicated apply converges a write that already happened on the origin.
    /// Optional so existing call sites that construct the applier without a gate
    /// continue to compile and behave exactly as before (isolation not enforced);
    /// the null default's <see cref="IReplicationTenantIsolationGate.IsActive"/> is
    /// <see langword="false"/>, so replication is byte-for-byte unchanged when
    /// tenancy is off.
    /// </summary>
    private readonly IReplicationTenantIsolationGate? _tenantIsolationGate = tenantIsolationGate;

    /// <summary>
    /// Optional inbound receive fence. When non-<see langword="null"/> and a
    /// tree's receive fence is engaged by an in-flight restore saga, peer
    /// entries for that tree are deferred (returned as an un-applied no-op with
    /// the HWM unchanged) rather than union-merged, so a laggard's post-cut
    /// entries cannot re-advance a tree that has already flipped. Optional so
    /// existing call sites that construct the applier without a gate continue to
    /// compile and behave as before (never paused).
    /// </summary>
    private readonly IReplicationReceiveGate? _receiveGate = receiveGate;

    private readonly ILogger<ReplicationApplier> _logger =
        logger ?? NullLogger<ReplicationApplier>.Instance;

    /// <summary>
    /// One-shot guard for the "no enrollment source wired" misconfiguration
    /// warning (issue #1398). Flipped to 1 the first time the fail-closed
    /// <see cref="InboundTreeAdmission.RejectNoEnrollmentSource"/> arm drops an
    /// entry, so the diagnostic - and its per-entry string interpolation - fires
    /// once per applier rather than on every dropped inbound entry. Never
    /// touched on the steady-state (enrolled) apply path.
    /// </summary>
    private int _noEnrollmentSourceWarned;

    /// <summary>
    /// Optional receiver-side applied-content index. When non-<see langword="null"/>
    /// and the entry's tree has
    /// <see cref="LatticeReplicationOptions.ContentHashDedupEnabled"/>
    /// set, a successfully-applied point-<see cref="MutationKind.Set"/>
    /// records its key-to-content-hash mapping so a subsequent inbound
    /// content-manifest exchange can report the receiver already holds
    /// the content; an applied <see cref="MutationKind.Delete"/> removes
    /// the key and a <see cref="MutationKind.DeleteRange"/> invalidates
    /// the whole tree's index. Maintained off-path-free when the
    /// content-hash dedup master switch is off (the index stays empty).
    /// </summary>
    private readonly ReceiverAppliedContentIndex? _appliedContentIndex = appliedContentIndex;

    /// <summary>
    /// Optional injectable view of the host's replication configuration. When
    /// non-<see langword="null"/> it is the canonical signal for whether a
    /// participant tree is replicated on this receiver (see
    /// <see cref="IsTreeReplicatedHere"/>): the production
    /// <see cref="ConfiguredLatticeReplicationContext"/> reports a non-null
    /// <see cref="ILatticeReplicationContext.ResolveMergeMode"/> for exactly
    /// the trees that are replicated here (it delegates to the same per-tree
    /// resolver the shipper, change feed, and bootstrap path consult), and a
    /// host that opts trees in through a custom resolver is honoured too.
    /// Optional so existing call sites that construct the applier without a
    /// context continue to compile, falling back to the raw
    /// <see cref="LatticeReplicationOptions.ReplicatedTrees"/> map.
    /// </summary>
    private readonly ILatticeReplicationContext? _replicationContext = replicationContext;

    /// <summary>
    /// Optional per-peer telemetry sink. When non-<see langword="null"/>
    /// the batch-apply path records an inbound success
    /// (<see cref="ReplicationPeerStats.RecordInboundSuccess(string, string)"/>)
    /// or failure
    /// (<see cref="ReplicationPeerStats.RecordInboundError(string, string)"/>)
    /// per per-origin run keyed by the entries'
    /// <see cref="WalRecord.OriginClusterId"/>, so the bidirectional
    /// <c>peer.last_contact_seconds{direction="inbound"}</c> and
    /// <c>peer.consecutive_errors{direction="inbound"}</c> observable
    /// gauges surface receiver-side liveness. Optional so existing
    /// call sites (and tests) that construct the applier without a
    /// stats sink continue to compile.
    /// </summary>
    private readonly ReplicationPeerStats? _peerStats = peerStats;

    /// <summary>
    /// Per-tree hint: whether this silo last observed the tree's durable
    /// causal-apply buffer (<see cref="ICausalApplyBufferGrain"/>) holding
    /// entries. Absent means this silo has not touched the tree's buffer since
    /// it started, which triggers a first-touch drain (re-arming entries a
    /// previous process parked). It only gates the drain call on the hot
    /// path; liveness does not depend on it being current (see
    /// <see cref="DrainBufferAsync"/>).
    /// </summary>
    private readonly ConcurrentDictionary<string, bool> _bufferMayHoldEntries = new(StringComparer.Ordinal);

    /// <summary>
    /// Per-tree shadow-forward dedupe caches, lazily created on first
    /// non-range-delete entry per tree. Each cache holds a bounded
    /// FIFO of recently-applied
    /// <c>(originClusterId, timestamp, key, op)</c> identity tuples and is
    /// the primary exact-identity dedup for incremental point writes: it
    /// rejects the duplicate-emit pair a structural rewrite (shard split /
    /// merge) generates when it shadow-forwards a user write into a
    /// different shard, and any other recent re-delivery, without a leaf
    /// hop. There is no per-origin HLC drop threshold for point writes but
    /// the bootstrap drop floor (#1060, #4463, #4549), so a
    /// re-delivery evicted from the bounded cache under sustained churn falls
    /// through to the idempotent leaf-level last-writer-wins apply, which is
    /// a no-op for identical bytes.
    /// </summary>
    private readonly ConcurrentDictionary<string, RecentApplyCache> _dedupeCaches =
        new(StringComparer.Ordinal);

    /// <summary>
    /// Per-<c>(treeId, originClusterId)</c> highest applied source HLC. Feeds
    /// the observability-only
    /// <see cref="LatticeReplicationMetrics.ApplyFifoViolations"/> diagnostic:
    /// a successful apply whose source HLC is below the recorded maximum for
    /// its origin increments that counter. Out-of-order arrival is expected
    /// under correct operation - source HLCs are stamped per leaf and the WAL
    /// partitions by key hash, so one origin's HLC stream is not monotonic in
    /// delivery order (issue #1060) - so a non-zero rate is not by itself a
    /// fault, and a violation does not change apply behaviour: the entry is
    /// still applied. Updated on successful apply (not on park) and keeps the
    /// pointwise maximum, so the tracker reflects "what has been merged"
    /// rather than "what has been observed".
    /// </summary>
    private readonly ConcurrentDictionary<(string TreeId, string Origin), HybridLogicalClock> _lastAppliedSourceHlc =
        new();

    /// <inheritdoc />
    public async Task<ApplyResult> ApplyAsync(WalRecord entry, CancellationToken cancellationToken = default)
    {
        // SYSTEM-ORIGIN APPLY BYPASS (issue #982). Replication-applied writes to
        // the reserved membership/auth system trees (and every other replicated
        // tree) are receiver-side convergence, not user writes: the remote
        // cluster already authorized the originating write, and the "caller" on
        // this side has no user identity. Enter the system-origin scope for the
        // whole apply so the core access gate is bypassed on every sub-path this
        // method drives - both the LWW apply seam (which writes below the gate)
        // and the CRDT/prepared paths that route through the gated public
        // ILattice methods (ApplyCrdtDeltaAsync / SetAsync). Without this a
        // replicated policy revoke would be rejected by the receiver's own gate
        // because the apply has no subject. The scope flows on RequestContext to
        // every outgoing grain call and is nest-safe/idempotent on dispose; it
        // does not affect WAL capture, re-shipping, or the change feed.
        using var systemOrigin = LatticeAccessGateContext.EnterSystemOrigin();

        // Apply-duration instrumentation: record the wall-clock duration
        // of every terminal apply outcome (success / dedup / failure /
        // parked-causal-buffer) into the apply.duration histogram. The
        // stopwatch is allocation-free (a long timestamp captured via
        // Stopwatch.GetTimestamp); the outcome local is updated before
        // each return so the finally records the matching tag value.
        // A throw out of the body unwinds with the default outcome
        // (failure), which is correct because every uncaught exception
        // here represents a failed apply attempt.
        var startTimestamp = Stopwatch.GetTimestamp();
        var outcome = LatticeReplicationMetrics.OutcomeFailure;
        try
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (string.IsNullOrEmpty(entry.TreeId))
            {
                throw new ArgumentException("WalRecord.TreeId must be non-empty.", nameof(entry));
            }

            if (string.IsNullOrEmpty(entry.OriginClusterId))
            {
                throw new ArgumentException(
                    "WalRecord.OriginClusterId must be non-empty for replication apply.",
                    nameof(entry));
            }

            // RECEIVER-SIDE ENROLLMENT / MERGE-MODE GATE (issue #1267). The
            // inbound apply path must not write a tree this cluster kept
            // cluster-local by not enrolling it: the core ThrowIfSystemTree
            // reserved-prefix check covers only the `_lattice_` core trees, not
            // the `sys-`-prefixed authorization / identity trees, and the
            // peer-supplied OriginClusterId is unverified. Reject an entry whose
            // tree is not enrolled here (drop it - a non-enrolled tree id is
            // peer-controlled, so dead-lettering it would let a peer spawn
            // unbounded DLQ activations) and dead-letter an entry whose
            // peer-supplied wire mode disagrees with the locally resolved mode
            // for an enrolled tree (re-resolving the mode locally rather than
            // trusting the wire field). If the receiver has no enrollment source
            // wired at all the gate cannot be evaluated, so it fails closed and
            // drops the entry too (issue #1398). Enforced before any grain call
            // so the rejection is cheap and covers every transport that funnels
            // through the applier.
            switch (ClassifyInboundTree(in entry))
            {
                case InboundTreeAdmission.RejectNotReplicated:
                    _logger.LogWarning(
                        "Rejected inbound replication entry for tree '{Tree}' from origin '{Origin}': "
                        + "the tree is not enrolled for replication on this receiver.",
                        entry.TreeId, entry.OriginClusterId);
                    await RecordNotEnrolledLostAsync(entry.OriginClusterId, [entry.Timestamp], cancellationToken);
                    await NotifyCrossTreeParticipantAbsentAsync(entry, cancellationToken);
                    outcome = LatticeReplicationMetrics.OutcomeRejectedNotReplicated;
                    return new ApplyResult { Applied = false, HighWaterMark = HybridLogicalClock.Zero };

                case InboundTreeAdmission.RejectNoEnrollmentSource:
                    // Fail closed on ambiguity (issue #1398): with no enrollment
                    // source wired at all the gate cannot be evaluated, so the
                    // entry is dropped like a non-enrolled tree (no dead-letter -
                    // the tree id is peer-controlled). Unreachable in production
                    // (the context is always registered); reachable only by a
                    // mis-wired hand-built applier, so warn once - the interpolated
                    // message must not allocate per inbound entry on this arm.
                    if (Interlocked.Exchange(ref _noEnrollmentSourceWarned, 1) == 0)
                    {
                        _logger.LogWarning(
                            "Dropping inbound replication entry for tree '{Tree}' from origin '{Origin}': "
                            + "no replication enrollment source is configured on this receiver "
                            + "(no ILatticeReplicationContext and no ReplicatedTrees map), so the "
                            + "enrollment gate cannot be evaluated. All inbound entries are dropped "
                            + "until a replication context is wired. This warning is logged once.",
                            entry.TreeId, entry.OriginClusterId);
                    }
                    outcome = LatticeReplicationMetrics.OutcomeRejectedNotReplicated;
                    return new ApplyResult { Applied = false, HighWaterMark = HybridLogicalClock.Zero };

                case InboundTreeAdmission.RejectModeMismatch:
                    var expectedMode = ResolveLocalMergeMode(entry.TreeId, out _)!.Value;
                    _logger.LogWarning(
                        "Rejected inbound replication entry for tree '{Tree}' from origin '{Origin}': "
                        + "wire merge mode '{WireMode}' disagrees with the locally resolved mode '{LocalMode}'.",
                        entry.TreeId, entry.OriginClusterId, entry.Mode, expectedMode);
                    if (!await TryDeadLetterAsync(entry, DeadLetterModeMismatchAsync(entry, expectedMode, cancellationToken)).ConfigureAwait(false))
                    {
                        // The dead-letter queue is full (#4603): defer rather than
                        // acknowledge an entry nothing holds.
                        outcome = LatticeReplicationMetrics.OutcomeDedup;
                        return new ApplyResult { Applied = false, HighWaterMark = HybridLogicalClock.Zero, Deferred = true };
                    }

                    outcome = LatticeReplicationMetrics.OutcomeRejectedModeMismatch;
                    return new ApplyResult { Applied = false, HighWaterMark = HybridLogicalClock.Zero, DeadLettered = true };
            }

            // RECEIVER-SIDE TENANT-ISOLATION GATE (issue #1633). After the tree is
            // confirmed enrolled here, keep the write inside its correct tenant
            // namespace. The owning tenant is derived from the tree id alone (never
            // from a wire-supplied field), so a peer cannot redirect a write into a
            // foreign tenant. A write whose tree names a non-existent tenant, or a
            // tenant not resident in this serving region, is refused and
            // dead-lettered (the tree is enrolled and therefore bounded). The transport
            // acknowledges the refusal rather than asking the sender to re-ship. This is the isolation boundary
            // only: it never gates on quota (a replicated apply converges a write
            // that already happened on the origin), and it is bypassed entirely when
            // tenancy is off - the null gate's IsActive is false, so this is a single
            // bool read that leaves replication byte-for-byte unchanged. Platform /
            // definition trees and bare legacy trees always admit, so definitions
            // converge everywhere.
            if (_tenantIsolationGate is not null && _tenantIsolationGate.IsActive)
            {
                var decision = await _tenantIsolationGate
                    .EvaluateAsync(
                        entry.TreeId,
                        ReplicationSourceLineageScope.CurrentAuthenticatedSenderClusterId,
                        cancellationToken).ConfigureAwait(false);
                if (decision != ReplicationTenantIsolationDecision.Admit)
                {
                    if (!await TryDeadLetterAsync(entry, DeadLetterTenantIsolationAsync(entry, decision, cancellationToken)).ConfigureAwait(false))
                    {
                        // The dead-letter queue is full (#4603): defer rather than
                        // acknowledge an entry nothing holds.
                        outcome = LatticeReplicationMetrics.OutcomeDedup;
                        return new ApplyResult { Applied = false, HighWaterMark = HybridLogicalClock.Zero, Deferred = true };
                    }

                    outcome = decision switch
                    {
                        ReplicationTenantIsolationDecision.RejectOutOfRegion => LatticeReplicationMetrics.OutcomeRejectedTenantOffline,
                        ReplicationTenantIsolationDecision.RejectSuspendedTenant => LatticeReplicationMetrics.OutcomeRejectedSuspendedTenant,
                        ReplicationTenantIsolationDecision.RejectSourceNotResident => LatticeReplicationMetrics.OutcomeRejectedTenantSourceNotResident,
                        ReplicationTenantIsolationDecision.RejectMissingSourceIdentity => LatticeReplicationMetrics.OutcomeRejectedMissingSourceIdentity,
                        _ => LatticeReplicationMetrics.OutcomeRejectedForeignTenant,
                    };
                    return new ApplyResult
                    {
                        Applied = false,
                        HighWaterMark = HybridLogicalClock.Zero,
                        DeadLettered = true,
                        TenantIsolationRefused = decision is ReplicationTenantIsolationDecision.RejectSourceNotResident
                            or ReplicationTenantIsolationDecision.RejectMissingSourceIdentity,
                    };
                }
            }

            // SOURCE LINEAGE (issues #4673, #4707). An entry its sender read under
            // a source lineage this tree no longer holds - before a source restore,
            // purge and recreate, or alias move, arriving after this tree drained
            // the new lineage - must not land, whichever path delivers it: a push,
            // the causal-buffer drain, or a dead-letter replay. Checked after the
            // enrollment and tenant gates, so a peer-controlled tree id activates
            // no coordinator.
            var lineageVerdict = await AdmitSourceLineageAsync(entry.TreeId, cancellationToken).ConfigureAwait(false);
            if (lineageVerdict != ReplicationSourceLineageGate.Verdict.Apply)
            {
                outcome = LatticeReplicationMetrics.OutcomeDedup;
                return SourceLineageRefusal(lineageVerdict);
            }

            // DURABLE RECEIVE FENCE (issue #1173). While a cross-cluster restore
            // saga has paused inbound apply for this tree, peer entries must not
            // be admitted: an early-flipping cluster that applied a laggard's
            // still-advanced post-cut entries would union-merge and re-advance
            // itself. Defer the entry with an explicit Deferred=true signal (and
            // HWM unchanged) so the receive path returns a not-accepted,
            // cursor-preserving ack; the sender keeps its cursor and re-ships the
            // same entry once the fence lifts on global completion. The gate is
            // fronted by a short in-memory cache so this is not a per-entry grain
            // call.
            //
            // The answer carries the fence's epoch, and the admitted entry is
            // stamped with it (issue #4593): a restored copy refuses an entry
            // admitted under an epoch older than its restore's pause, so a
            // stale cached answer can never carry a pre-cutover write onto it.
            if (_receiveGate is not null)
            {
                var observed = await _receiveGate.ObserveAsync(entry.TreeId, cancellationToken).ConfigureAwait(false);
                if (observed.Paused)
                {
                    outcome = LatticeReplicationMetrics.OutcomeDedup;
                    return new ApplyResult
                    {
                        Applied = false,
                        HighWaterMark = HybridLogicalClock.Zero,
                        Deferred = true,
                        ReceiveFenced = true,
                    };
                }

                ReplicationAdmissionEpoch.Stamp(entry.TreeId, observed.Epoch);
            }

            // Defence-in-depth: tombstone-reap envelopes
            // (`MutationKind.Tombstone`) are local structural cleanup
            // records and are filtered out at the producer boundary by
            // `ReplicationShipperGrain.ShouldShip` / `ChangeFeed.Subscribe`.
            // A receiver should therefore never see one in the steady
            // state; an older shipper or a hand-built apply call site
            // could still deliver one. Surface it as an explicit
            // dedup-shaped no-op (Applied=false, HWM unchanged) so the
            // entry is acknowledged without faulting the apply loop.
            // WalRecord does carry the mutation category (Category), but Op
            // alone identifies a tombstone-reap envelope, so the guard keys on
            // Op directly.
            if (entry.Op == MutationKind.Tombstone)
            {
                outcome = LatticeReplicationMetrics.OutcomeDedup;
                return new ApplyResult { Applied = false, HighWaterMark = HybridLogicalClock.Zero };
            }

            var resolved = options.Get(entry.TreeId);
            if (ReplicationReceiveDedup.IsOwnOrigin(entry.OriginClusterId, resolved.ClusterId))
            {
                // This is the receiving cluster's ONLY enforcement that a
                // local-origin entry is never applied back onto its authoring
                // cluster. Do not read the outbound `ShouldShip` origin filter
                // as the primary with this as backup: `ShouldShip` is a private
                // filter on the *sending* side. On cluster A it decides what A
                // ships; it cannot decide what A receives. Treating it as the
                // primary makes the guarantee a trust assumption about another
                // process's build, and the fourth clause of that reading
                // concedes the case in terms - hand-built apply pipelines and
                // tests can hand us such an entry directly.
                //
                // What this guard actually carries: it is the reason a txid can
                // never land in both of the registry's cross-tree delegation
                // maps, since the receiver row is written only for an entry
                // whose origin is foreign. That premise is stated on both maps
                // in TxRegistryState and enforced independently at the registry
                // itself, because this file is one transport binding and the
                // core seam is public.
                outcome = LatticeReplicationMetrics.OutcomeDedup;
                return new ApplyResult { Applied = false, HighWaterMark = HybridLogicalClock.Zero };
            }

            // Range deletes carry the producer's issue HLC, but a range spans many
            // keys and is naturally idempotent at the leaf layer, so the per-origin
            // HWM point-write dedupe path does not apply to them. Range applies
            // are naturally idempotent at the leaf layer.
            if (entry.Op == MutationKind.DeleteRange)
            {
                // Defence-in-depth: a DeleteRange entry tagged with
                // atomic-batch metadata (AtomicBatchSize > 0) is a
                // producer-contract violation - the producer's
                // SetManyAtomicAsync surface emits only Set/Delete, never
                // DeleteRange, so atomic-batch stamps on a range op are
                // intrinsic ambiguity (no consistent saga key, no
                // single-HLC commit point). Surface it as an explicit
                // ArgumentException so the producer fails fast rather
                // than the receiver silently applying a non-atomic range
                // delete that carries an unfulfilled atomic-batch
                // promise. The violation is producer-shaped, not
                // receiver-shaped - the wire slot remains additive on
                // every WalRecord so the receiver-side prepared-Set /
                // prepared-Delete primitive can route Set/Delete entries
                // through the per-tx pending bucket while DeleteRange
                // entries are explicitly rejected here.
                if (entry.AtomicBatchSize > 0)
                {
                    throw new ArgumentException(
                        "WalRecord.Op=DeleteRange must not carry atomic-batch metadata "
                        + "(AtomicBatchSize > 0). Atomic batches must contain only Set / Delete entries; "
                        + "range deletes are emitted by the producer's DeleteRangeAsync surface, not "
                        + "SetManyAtomicAsync.",
                        nameof(entry));
                }

                await ApplyRangeAsync(entry, cancellationToken);
                InvalidateAppliedContentIndexForRange(in entry, resolved);
                outcome = LatticeReplicationMetrics.OutcomeSuccess;
                return new ApplyResult { Applied = true, HighWaterMark = HybridLogicalClock.Zero };
            }

            // Saga terminal-mark records (TxCommit / TxAbort) are
            // saga-id-keyed and idempotent on the receiver
            // (per-tree TxRegistry repeat-same-outcome no-op + per-leaf
            // _recentlyTerminal HashSet dedup). They bypass the
            // shadow-forward dedup cache and
            // the causal-buffer parking path: those primitives are
            // per-key data-flow dedup primitives and have no defined
            // semantics on saga linearization records. The receiver-side
            // ApplyTxTerminalAsync routes the mark through the per-tree
            // ITxRegistryGrain (the linearization point readers dial
            // back through) and the addressed shard's
            // AppendTxTerminalAsync under a LatticeHlcOverrideContext
            // so the receiver's local WAL append re-stamps the source
            // cluster's terminal HLC verbatim - preserving the
            // cross-cluster ordering invariant on receiver replays.
            if (entry.Op is MutationKind.TxCommit or MutationKind.TxAbort)
            {
                await ApplyTxTerminalCoreAsync(entry, cancellationToken);
                outcome = LatticeReplicationMetrics.OutcomeSuccess;
                return new ApplyResult { Applied = true, HighWaterMark = HybridLogicalClock.Zero };
            }

            var hwmGrain = GetHwmGrain(entry.TreeId);
            var admission = await hwmGrain.GetAdmissionAsync(entry.OriginClusterId!, cancellationToken);
            var hwm = admission.HighWaterMark;

            // Bootstrap drop floor (#4549): the tree's last full bootstrap
            // already reflects every write of this origin stamped below the
            // source's low watermark at export open and not held there, so a
            // late delivery of one is acknowledged without being merged; merged,
            // a write the source has since deleted and reaped would come back.
            // While the import has not closed stable the floor is provisional and
            // the delivery is deferred instead: an unstable import clears the
            // floor, and a dropped delivery is never re-sent. The drain's own
            // rows are exempt. Every other write is stamped with the floor epoch
            // it was admitted under, so a shard armed by a later install refuses
            // it rather than let it land after that bootstrap's reconcile scan.
            if (!LatticeBootstrapApplyContext.IsActive)
            {
                if (admission.Drops(entry.Timestamp))
                {
                    if (admission.FloorProvisional)
                    {
                        outcome = LatticeReplicationMetrics.OutcomeBootstrapFloorDeferred;
                        return new ApplyResult { Applied = false, HighWaterMark = hwm, Deferred = true };
                    }

                    outcome = LatticeReplicationMetrics.OutcomeBootstrapFloorDropped;
                    return new ApplyResult { Applied = false, HighWaterMark = hwm };
                }

                ReplicationFloorAdmission.Stamp(admission.FloorEpoch);
            }

            // Apart from the bootstrap drop floor above, there is NO per-origin
            // HLC drop threshold for point writes - neither the
            // incrementally-advanced diagonal nor a snapshot-pinned floor. The
            // drop floor is sound where these are not because it is the
            // source's per-origin applied low watermark, which is downward-
            // closed (#4586), and is final only once its import closed stable.
            //
            // The source HLC is stamped per leaf (BPlusLeafGrain's own
            // clock) and WAL/replog partitions are keyed by
            // WalPartitionHash(key), so many independent per-leaf HLC
            // streams interleave within one origin cluster. In WAL-append
            // (delivery) order the per-origin HLC is therefore NOT
            // monotonic: a genuinely-new point write to a distinct key
            // routinely arrives with a source HLC below the highest
            // already-applied source HLC for the same origin. Gating on
            // the incremental diagonal (`entry.Timestamp <= hwm`) treated
            // every such entry as a duplicate and silently discarded it -
            // the receiver half of the #1060 replication-gap (US
            // shipped == EU applied == 1041 of 3967).
            //
            // A snapshot-pinned floor is not a valid threshold either, for
            // the same reason (#4463): no single HLC per origin is
            // downward-closed over what a snapshot holds. The bootstrap
            // pin seals the source coordinate at the maximum HLC anywhere
            // in the snapshot, so a later source write on a leaf whose
            // clock is at or below it is not in the snapshot; and a third
            // origin's coordinate is the source's maximum applied HLC,
            // which is non-monotonic in delivery order. Dropping at or
            // below either silently lost writes the snapshot never held.
            //
            // Correctness for every point write is instead upheld by the
            // shadow-forward identity cache below (exact (origin, hlc, key,
            // op) tuple) plus the leaf-level per-key LWW guard
            // (re-applying an already-present (key, source-HLC) is a
            // no-op), exactly as for steady-state replication since #1060.
            // A below-diagonal entry that survives both is a new write; its
            // out-of-order arrival is surfaced (observability-only) by the
            // FIFO-violation counter in RecordFifoState.
            var isBootstrapDrain = LatticeBootstrapApplyContext.IsActive;
            var isPreparedAtomicBatch = entry.IsPrepared && entry.AtomicBatchSize > 0;
            // Shadow-forward dedupe cache: a structural rewrite (shard
            // split / merge) that shadow-forwards a
            // user write into a different shard generates a duplicate
            // emit pair with identical (origin, hlc, key, op). This cache
            // is the exact-identity dedup for point writes (there is no
            // HLC drop threshold above); it catches recent re-deliveries
            // without a leaf hop, and any re-delivery evicted from the
            // bounded cache falls through to the idempotent leaf-level LWW
            // apply (a no-op for identical bytes). Range deletes bypass it
            // because one HLC identifies a range operation rather than a point write.
            // A bootstrap drain dedupes within the copy it writes into; a hit in
            // the live cache, which outlives an aborted copy, is only a
            // candidate that the copy itself must confirm (#5689).
            var cache = isBootstrapDrain
                ? DrainDedupeCache(entry.TreeId, resolved.ShadowForwardDedupeCacheSize)
                : _dedupeCaches.GetOrAdd(
                    entry.TreeId,
                    static (_, capacity) => new RecentApplyCache(capacity),
                    resolved.ShadowForwardDedupeCacheSize);
            if (!cache.TryAdd(entry, out var duplicateInFlight))
            {
                if (duplicateInFlight)
                {
                    // IN-FLIGHT DUPLICATE (#4465). The delivery holding this
                    // identity's reservation has not completed its apply or
                    // park yet, and it can still be aborted (a restart
                    // mid-call, or a failure whose transport-level response
                    // the sender has already moved past). Acknowledging this
                    // duplicate as applied would move the sender's cursor
                    // past an entry that may then be neither applied nor
                    // dead-lettered. Defer it instead, exactly as the receive
                    // fence does: a not-accepted, cursor-preserving ack, so
                    // the sender re-sends and the re-delivery is classified
                    // once the first delivery has completed or rolled back.
                    outcome = LatticeReplicationMetrics.OutcomeDedup;
                    return new ApplyResult { Applied = false, HighWaterMark = hwm, Deferred = true };
                }

                outcome = LatticeReplicationMetrics.OutcomeShadowForwardDedup;
                return new ApplyResult { Applied = false, HighWaterMark = hwm };
            }

            bool alreadyInCopy;
            try
            {
                alreadyInCopy = isBootstrapDrain && await IsDrainRowAlreadyInCopyAsync(entry);
            }
            catch
            {
                cache.Remove(entry);
                throw;
            }

            if (alreadyInCopy)
            {
                cache.Complete(entry);
                outcome = LatticeReplicationMetrics.OutcomeShadowForwardDedup;
                return new ApplyResult { Applied = false, HighWaterMark = hwm };
            }

            // Roll back the cache reservation if the apply pipeline
            // throws (or is cancelled) after TryAdd succeeded. Without
            // rollback, a transient apply failure would leave a phantom
            // cache entry that suppresses the transport's retry path:
            // the retry would observe TryAdd=false (cache hit), classify
            // the call as Applied=false (shadow-forward-dedup), and the
            // dead-letter decorator's retry-counter contract would clear
            // the failure counter on what looks like a filtered call -,
            // silently dropping the entry until FIFO eviction admits a
            // future retry. The reservation is in flight until the apply
            // completes, and is then marked completed so a later duplicate is
            // acknowledged as a genuine re-delivery (#4465). The park branch
            // releases the reservation once the durable buffer holds the
            // entry: the buffer then dedups the parked entry's re-deliveries
            // itself (#4464).
            try
            {
                // Causal-plus dependency check. Skip the fetch entirely
                // when the entry carries no declared dependencies - legacy
                // peers and pre-causal-plus entries decode VectorClock as null
                // and must continue to apply unconditionally on the existing
                // HWM-only path so this code is wire-compatible with the
                // additive vector-clock schema slot.
                //
                // Phase D1c: saga prepare-phase entries
                // (IsPrepared && AtomicBatchSize > 0) bypass the
                // causal-park gate:
                // parallel cross-leaf saga writes carry VectorClock
                // frontiers whose entries point at sibling per-leaf
                // clocks, and parking them would produce a
                // chicken-and-egg deadlock with their not-yet-arrived
                // siblings. The per-leaf AddPreparedMutation routes
                // the entry into the pending-tx bucket where causal
                // ordering across the saga's keys is irrelevant -
                // the terminal flip is the single atomic-visibility
                // transition.
                if (!isPreparedAtomicBatch
                    && CausalApplyBuffer.RequiredDependencies(entry, resolved.ClusterId) is { } required)
                {
                    var verdicts = await hwmGrain.CheckDependenciesAsync([required], cancellationToken);
                    var verdict = verdicts.Length == 0 ? CausalDependencyVerdict.Unmet : verdicts[0];
                    if (verdict == CausalDependencyVerdict.Lost)
                    {
                        // A dependency names a write this tree acknowledged and then
                        // lost for good (#4603): the entry can never apply in causal
                        // order, so dead-letter it as a terminal state. A full queue
                        // defers it instead, so nothing is acknowledged and lost.
                        cache.Remove(entry);
                        if (!await TryDeadLetterDependencyLostAsync(entry, cancellationToken))
                        {
                            outcome = LatticeReplicationMetrics.OutcomeDedup;
                            return new ApplyResult { Applied = false, HighWaterMark = hwm, Deferred = true };
                        }

                        outcome = LatticeReplicationMetrics.OutcomeRejectedDependencyLost;
                        return new ApplyResult { Applied = false, HighWaterMark = hwm, DeadLettered = true };
                    }

                    if (verdict == CausalDependencyVerdict.Unmet)
                    {
                        await ParkAsync(entry, cancellationToken);
                        // The durable buffer now holds the entry and dedups its
                        // re-deliveries itself, so release the shadow-forward
                        // reservation: this per-silo cache must not outlive the
                        // park, or a re-delivery after the drain - or a
                        // dead-letter replay on this silo - would be suppressed.
                        cache.Remove(entry);
                        outcome = LatticeReplicationMetrics.OutcomeParkedCausalBuffer;
                        return new ApplyResult { Applied = false, HighWaterMark = hwm };
                    }
                }

                await ApplyPointAsync(entry);
                cache.Complete(entry);
                if (isBootstrapDrain)
                {
                    RecordDrainAppliedInLiveCache(entry, resolved.ShadowForwardDedupeCacheSize);
                }
                RecordApplyLag(entry);
                RecordAppliedContentForIndex(in entry, resolved);

                // Bootstrap-drain bypass: skip the per-origin HWM
                // advance and the per-(tree, origin) FIFO-violation
                // tracker for entries delivered through a
                // <see cref="LatticeBootstrapApplyContext"/> scope.
                // The drain produces entries whose per-origin HLCs
                // are not globally ordered (the snapshot exporter
                // visits shards/leaves in arbitrary order), so a
                // mid-drain advance can later suppress a still-pending
                // saga key with a strictly-earlier HLC and break
                // per-saga all-or-nothing visibility, and recording
                // those non-monotonic HLCs on
                // <c>_lastAppliedSourceHlc</c> would surface every
                // out-of-order shard arrival as a spurious
                // <see cref="LatticeReplicationMetrics.ApplyFifoViolations"/>
                // increment (the counter is documented as a
                // transport-side FIFO-regression signal, which is
                // expressly not what bootstrap delivery is). The
                // post-drain
                // <see cref="Grains.IReplicationHighWaterMarkGrain.MergeBootstrapFrontierAsync"/>
                // call installs the per-origin HWM at the snapshot
                // cut atomically; the first live-incremental entry
                // delivered after the pin seeds
                // <c>_lastAppliedSourceHlc</c> at the producer's
                // first post-pin HLC, which is the canonical FIFO
                // anchor for steady-state replication.
                if (isBootstrapDrain)
                {
                    outcome = LatticeReplicationMetrics.OutcomeSuccess;
                    return new ApplyResult { Applied = true, HighWaterMark = hwm };
                }

                RecordFifoState(entry);

                // Advance the HWM only after the apply commits, and record the
                // write's identity in the same call (issue #4586).
                var advanced = await hwmGrain.AdvanceAppliedAsync(
                    entry.OriginClusterId!, entry.Timestamp, AppliedIdentity(entry), advanceHighWaterMark: true, cancellationToken);
                var newHwm = advanced
                    ? entry.Timestamp
                    : await hwmGrain.GetAsync(entry.OriginClusterId!, cancellationToken);

                // A recorded identity may meet a parked entry's dependency whether
                // or not the high-water mark moved: a write below the mark is still
                // a new identity (issue #4586). Drain FIFO to a fixed point; the
                // call is skipped unless this silo last saw the buffer non-empty.
                if (advanced || !entry.IsPrepared)
                {
                    await DrainBufferAsync(entry.TreeId, cancellationToken);
                }

                outcome = LatticeReplicationMetrics.OutcomeSuccess;
                return new ApplyResult { Applied = true, HighWaterMark = newHwm };
            }
            catch (TxDecisionGateRefusedException ex) when (ex.Refusal is TxDecisionGateRefusal.DecisionGated or TxDecisionGateRefusal.RegistrationFenced)
            {
                // Issue #4485: a snapshot capture holds this tree's saga decision
                // gate (or a backup set holds its fence), so the receiver may not
                // record the replicated saga's decision or register its
                // cross-tree delegation yet. Defer exactly as the receive fence
                // does: a not-accepted, cursor-preserving ack, so the sender
                // re-ships the entry once the capture has released the registry.
                // The terminal tally the call recorded first is idempotent per
                // source shard, so the re-delivery re-evaluates it unchanged.
                cache.Remove(entry);
                outcome = LatticeReplicationMetrics.OutcomeDedup;
                return new ApplyResult { Applied = false, HighWaterMark = hwm, Deferred = true };
            }
            catch (CopyReceiveFencedException)
            {
                // Issue #4593: the apply routed to a restored copy whose receive
                // fence a coordinated restore still holds closed (its alias swap
                // ran after this entry passed the cached receive gate). Defer it
                // like the receive fence, so the sender re-ships it once the
                // restore's fence lifts and opens the copy.
                cache.Remove(entry);
                outcome = LatticeReplicationMetrics.OutcomeDedup;
                return new ApplyResult { Applied = false, HighWaterMark = hwm, Deferred = true };
            }
            catch (ReplicationFloorAdmissionStaleException)
            {
                // Issue #4549: a bootstrap drop floor was installed after this
                // entry was admitted, and its shard is armed against it. Defer it,
                // so the sender re-ships it and the re-delivery is admitted
                // against the floor.
                cache.Remove(entry);
                outcome = LatticeReplicationMetrics.OutcomeBootstrapFloorDeferred;
                return new ApplyResult { Applied = false, HighWaterMark = hwm, Deferred = true };
            }
            catch
            {
                cache.Remove(entry);
                throw;
            }
        }
        finally
        {
            RecordApplyDuration(entry.TreeId, entry.OriginClusterId ?? string.Empty, startTimestamp, outcome);
        }
    }

    /// <summary>
    /// Records a single sample on the <see cref="LatticeReplicationMetrics.ApplyDuration"/>
    /// histogram. Skipped when <paramref name="treeId"/> is empty so a
    /// validation throw on the tree-id guard does not publish a histogram
    /// sample with an empty <c>tree</c> tag (which would be unusable for
    /// per-tree alerting). The <paramref name="peerOriginClusterId"/> is
    /// emitted on the <see cref="LatticeReplicationMetrics.TagPeer"/>
    /// dimension so per-source-peer break-down is honoured by the
    /// instrument's documented schema; an empty value (e.g. when the
    /// origin guard threw before any apply work happened) is emitted
    /// verbatim rather than skipped so the histogram still records the
    /// failure outcome and operators get a stable cardinality. The
    /// duration is read via <see cref="Stopwatch.GetElapsedTime(long)"/>,
    /// which is allocation-free.
    /// </summary>
    private static void RecordApplyDuration(string treeId, string peerOriginClusterId, long startTimestamp, string outcome)
    {
        if (string.IsNullOrEmpty(treeId))
        {
            return;
        }

        var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
        LatticeReplicationMetrics.ApplyDuration.Record(
            elapsedMs,
            new System.Diagnostics.TagList
            {
                new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagTree, treeId),
                new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagPeer, peerOriginClusterId ?? string.Empty),
                new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagOutcome, outcome),
                LatticeTenantLabel.ForTree(treeId),
            });
    }

    /// <summary>
    /// Dead-letters <paramref name="entry"/> with reason
    /// <see cref="LatticeReplicationMetrics.ReasonDependencyLost"/> (#4603), or
    /// returns <see langword="false"/> when the dead-letter queue is full so the
    /// caller defers the entry rather than acknowledge and lose it.
    /// </summary>
    private async Task<bool> TryDeadLetterDependencyLostAsync(WalRecord entry, CancellationToken cancellationToken)
    {
        try
        {
            await EnqueueDeadLetterAsync(
                grainFactory.GetGrain<IReplicationDeadLetterGrain>(entry.TreeId),
                entry,
                failureReason: "A causal dependency of this entry names a write this cluster acknowledged and then lost "
                    + "(it was discarded from the dead-letter queue), so the entry can never be applied in causal order.",
                retryCount: 0,
                reasonTag: LatticeReplicationMetrics.ReasonDependencyLost,
                cancellationToken,
                ReplicationSourceLineageScope.CurrentAuthenticatedSenderClusterId,
                ReplicationSourceLineageScope.Current).ConfigureAwait(false);
            RecordDeadLetterFull(entry, full: false);
            return true;
        }
        catch (ReplicationDeadLetterQueueFullException)
        {
            RecordDeadLetterFull(entry, full: true);
            return false;
        }
    }

    /// <summary>
    /// Records a successfully-applied point mutation into the
    /// receiver-side applied-content index so a subsequent inbound
    /// content-manifest exchange can answer "did I already merge exactly this
    /// write?" (its source origin and HLC as well as its bytes, #4585). No-op when no index is
    /// registered or the tree's content-hash dedup master switch is off,
    /// so the index is maintained off-path-free under the default
    /// behaviour. Only last-writer-wins point Set / Delete entries that
    /// are not part of a not-yet-visible atomic-batch prepare phase are
    /// recorded: a Set stamps the key's content hash (computed with the
    /// same FNV-1a digest the sender manifests), a Delete removes the
    /// key. CRDT-mode entries are skipped because the receiver merges
    /// rather than overwrites them, so they are never elision-eligible
    /// and must always ship.
    /// </summary>
    private void RecordAppliedContentForIndex(in WalRecord entry, LatticeReplicationOptions resolved)
    {
        if (_appliedContentIndex is null
            || !resolved.ContentHashDedupEnabled
            || entry.Mode != LatticeMergeMode.LwwRegister
            || entry.IsPrepared
            || entry.AtomicBatchSize > 0
            || string.IsNullOrEmpty(entry.TreeId))
        {
            return;
        }

        if (entry.Op == MutationKind.Set)
        {
            // The write's own source identity is recorded with the hash (#4585):
            // the exchange elides only this exact write, and only while the leaf
            // still holds it or a newer one.
            _appliedContentIndex.RecordSet(
                entry.TreeId!,
                entry.Key ?? string.Empty,
                ReplicationContentHash.Compute(in entry),
                entry.OriginClusterId,
                entry.Timestamp,
                resolved.ContentHashDedupCacheSize);
        }
        else if (entry.Op == MutationKind.Delete)
        {
            _appliedContentIndex.RecordDelete(entry.TreeId!, entry.Key ?? string.Empty);
        }
    }

    /// <summary>
    /// Invalidates the receiver-side applied-content index for a tree
    /// after a range delete removed an arbitrary key span from the
    /// visible projection. The index has no range query, so the whole
    /// tree's entries are cleared rather than risk a stale "already
    /// holds" answer for a key the range delete removed (which would
    /// otherwise let the sender elide a payload the receiver no longer
    /// holds). Range deletes are rare, so the coarse clear is cheap; a
    /// cleared index simply reports subsequent manifest entries as
    /// missing until it re-populates. No-op when no index is registered
    /// or the tree's content-hash dedup master switch is off.
    /// </summary>
    private void InvalidateAppliedContentIndexForRange(in WalRecord entry, LatticeReplicationOptions resolved)
    {
        if (_appliedContentIndex is null
            || !resolved.ContentHashDedupEnabled
            || string.IsNullOrEmpty(entry.TreeId))
        {
            return;
        }

        _appliedContentIndex.InvalidateTree(entry.TreeId!);
    }

    /// <summary>
    /// Durably parks <paramref name="entry"/> in the per-tree
    /// <see cref="ICausalApplyBufferGrain"/> (#4464). The grain writes the
    /// entry before returning - so the caller may acknowledge it - and then
    /// re-checks the vector and drains, which closes the lost wakeup between
    /// this call's dependency check and the insert. Overflow evicts the
    /// oldest parked entry to the dead-letter queue inside the grain.
    /// </summary>
    private async Task ParkAsync(WalRecord entry, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        // Issue #4593: a parked entry is acknowledged and drained later, so the
        // fence is re-read UNCACHED now. An entry a stale cached answer admitted
        // while the fence is in fact paused, or admitted under an epoch a pause
        // has since superseded, is deferred instead of parked - the sender
        // re-ships it and a fresh admission stamps it again - so a parked entry
        // always carries the epoch current when it was parked. The drain stamps
        // that epoch, so a restored copy refuses an entry parked before its
        // restore's pause.
        long admissionEpoch = 0;
        if (_receiveGate is not null)
        {
            var fence = await grainFactory.GetGrain<ITreeReceiveFenceGrain>(entry.TreeId).ObserveAsync().ConfigureAwait(false);
            var superseded = ReplicationAdmissionEpoch.TryGet(out _, out var admittedUnder) && admittedUnder < fence.Epoch;
            if (fence.Paused || superseded)
            {
                throw new CopyReceiveFencedException(entry.TreeId, entry.TreeId, admittedBeforeRestore: superseded);
            }

            admissionEpoch = fence.Epoch;
        }

        // Issue #4707: the entry keeps the source lineage its sender stamped, so
        // its drain is checked against the lineage drained by then.
        var remaining = await GetBufferGrain(entry.TreeId)
            .ParkAuthenticatedAsync(
                entry,
                admissionEpoch,
                ReplicationSourceLineageScope.Current,
                ReplicationSourceLineageScope.CurrentAuthenticatedSenderClusterId)
            .ConfigureAwait(false);
        _bufferMayHoldEntries[entry.TreeId] = remaining > 0;
    }

    /// <summary>
    /// Asks the per-tree <see cref="ICausalApplyBufferGrain"/> to drain after
    /// a high-water-mark advance. The grain call is skipped on the hot path
    /// unless this silo has not yet touched the tree since it started (the
    /// first-touch re-arm after a restart) or last observed the tree's buffer
    /// non-empty. An entry parked through another silo while this silo's
    /// observation is stale is still drained by that silo's next advance, and
    /// in any case by the per-tree replication maintenance tick
    /// (<see cref="ReplicationMaintenanceGrain"/>), which drains every phase
    /// tick.
    /// </summary>
    private async Task DrainBufferAsync(string treeId, CancellationToken cancellationToken)
    {
        if (_bufferMayHoldEntries.TryGetValue(treeId, out var mayHoldEntries) && !mayHoldEntries)
        {
            return;
        }

        cancellationToken.ThrowIfCancellationRequested();
        var remaining = await GetBufferGrain(treeId).DrainAsync().ConfigureAwait(false);
        _bufferMayHoldEntries[treeId] = remaining > 0;
    }

    /// <summary>
    /// Applies one entry the <see cref="CausalApplyBufferGrain"/> drained
    /// because its causal dependencies are now satisfied: the point apply,
    /// the per-entry observability, and the high-water-mark advance a direct
    /// apply performs. Runs under the system-origin access scope, as
    /// <see cref="ApplyAsync"/> does. Throws on failure; the grain dead-letters
    /// the entry.
    /// <para>
    /// The entry is first checked against the source lineage it was stamped
    /// with when it was parked (issue #4707), through the same seam as a pushed
    /// entry: a verdict other than
    /// <see cref="ReplicationSourceLineageGate.Verdict.Apply"/> is returned
    /// without applying anything, and the grain discards a lineage-refused entry
    /// and keeps a transiently refused one parked.
    /// </para>
    /// </summary>
    internal async Task<ReplicationSourceLineageGate.Verdict> ApplyDrainedEntryAsync(
        WalRecord entry,
        long admissionEpoch,
        ReplicationSourceLineageStamp? sourceLineage,
        string? authenticatedSenderClusterId,
        CancellationToken cancellationToken)
    {
        using var systemOrigin = LatticeAccessGateContext.EnterSystemOrigin();
        using var lineageScope = ReplicationSourceLineageScope.EnterAuthenticatedDelivery(
            authenticatedSenderClusterId,
            sourceLineage);

        if (_tenantIsolationGate is not null && _tenantIsolationGate.IsActive)
        {
            var tenantDecision = await _tenantIsolationGate
                .EvaluateAsync(entry.TreeId, authenticatedSenderClusterId, cancellationToken)
                .ConfigureAwait(false);
            if (tenantDecision != ReplicationTenantIsolationDecision.Admit)
            {
                return tenantDecision switch
                {
                    ReplicationTenantIsolationDecision.RejectSourceNotResident =>
                        ReplicationSourceLineageGate.Verdict.RefuseTenantSourceNotResident,
                    ReplicationTenantIsolationDecision.RejectMissingSourceIdentity =>
                        ReplicationSourceLineageGate.Verdict.RefuseMissingTenantSourceIdentity,
                    _ => ReplicationSourceLineageGate.Verdict.RefuseTenantSource,
                };
            }
        }

        var lineageVerdict = await AdmitSourceLineageAsync(entry.TreeId, cancellationToken).ConfigureAwait(false);
        if (lineageVerdict != ReplicationSourceLineageGate.Verdict.Apply)
        {
            return lineageVerdict;
        }

        // Issue #4593: the drained entry carries the epoch it was parked under.
        ReplicationAdmissionEpoch.Stamp(entry.TreeId, admissionEpoch);
        var resolved = options.Get(entry.TreeId);
        await ApplyPointAsync(entry).ConfigureAwait(false);
        RecordApplyLag(entry);
        RecordFifoState(entry);
        RecordAppliedContentForIndex(in entry, resolved);
        await GetHwmGrain(entry.TreeId)
            .AdvanceAppliedAsync(entry.OriginClusterId!, entry.Timestamp, AppliedIdentity(entry), advanceHighWaterMark: true, cancellationToken)
            .ConfigureAwait(false);
        return lineageVerdict;
    }

    /// <summary>
    /// Marks the writes a not-enrolled tree's drop acknowledged as lost on their
    /// origin's frontier (issue #4586). The sender's low watermark passes a
    /// dropped write, so without the mark a dependent of it would be released
    /// although the write is never visible here; with it, the dependent is
    /// dead-lettered. The origin is wire-supplied, so a mark is recorded only for
    /// a configured <see cref="LatticeReplicationOptions.ReplicationPeers"/>
    /// member when that list is set, which bounds the frontiers a peer can make
    /// this receiver keep.
    /// </summary>
    private Task RecordNotEnrolledLostAsync(string? originClusterId, IReadOnlyCollection<HybridLogicalClock> dropped, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(originClusterId) || dropped.Count == 0)
        {
            return Task.CompletedTask;
        }

        var peers = options.CurrentValue.ReplicationPeers;
        if (peers is not null && !peers.Contains(originClusterId))
        {
            return Task.CompletedTask;
        }

        return grainFactory.GetGrain<IReplicationOriginFrontierGrain>(originClusterId)
            .RecordLostAsync(dropped, cancellationToken);
    }

    /// <summary>
    /// The identity an applied <paramref name="entry"/> records on the tree's
    /// high-water-mark grain (issue #4586): its source HLC, or nothing for a saga
    /// prepare, which is not visible until its terminal - a dependent of it is
    /// decided by the origin's frontier instead.
    /// </summary>
    private static HybridLogicalClock[] AppliedIdentity(in WalRecord entry) =>
        entry.IsPrepared ? Array.Empty<HybridLogicalClock>() : [entry.Timestamp];

    private ICausalApplyBufferGrain GetBufferGrain(string treeId) =>
        grainFactory.GetGrain<ICausalApplyBufferGrain>(treeId);
    private Task ApplyPointAsync(WalRecord entry)
    {
        var apply = grainFactory.GetGrain<IReplicationApplyGrain>(entry.TreeId);

        // Saga prepare-phase entries (IsPrepared==true) route through
        // the prepared-apply seam so the receiver leaf parks them in
        // its per-tx pending bucket rather than flipping the visible
        // projection. The terminal record arriving subsequently via
        // ApplyTxTerminalAsync is the per-shard linearization point
        // that flips pending into visible (or drops on abort). Both
        // plain LWW saga writes (the value-only SetManyAtomicAsync
        // surface) AND staged-CRDT writes ride this seam: a CRDT-mode
        // prepared entry carries its typed Delta + Mode through
        // ApplyPreparedSetAsync so the receiver folds the per-replica
        // delta into its current visible state on the terminal commit
        // (the per-replica union) rather than installing the prepared
        // merged-state value last-writer-wins. LWW-mode prepared entries
        // leave Delta null and stay on the byte-for-byte unchanged path.
        if (entry.IsPrepared && entry.Op is MutationKind.Set or MutationKind.Delete)
        {
            return ApplyPreparedPointAsync(apply, entry);
        }

        return entry.Op switch
        {
            // The null-Value guard applies only to LwwRegister, whose
            // Value is the canonical payload the receiver writes
            // verbatim. A CRDT-mode Set carries its contribution either
            // as a typed Delta (the steady-state incremental path - the
            // encoder strips Value when a typed Delta is present) or as
            // a full-state Value with no Delta (the bootstrap
            // committed-projection path - a snapshot compacts the WAL
            // into committed state, so the individual deltas are gone
            // and only the merged full state remains). Each
            // ApplyTypedDeltaAsync overload routes on Delta presence:
            // present -> typed-delta fold; absent -> state-based merge
            // of the full Value. A CRDT-mode entry that arrives with
            // both Value and Delta null is still a hard error and is
            // surfaced inside the dispatch.
            MutationKind.Set when entry.Value is null
                && entry.Mode == LatticeMergeMode.LwwRegister
                => throw new ArgumentException(
                    "WalRecord.Value must be non-null for MutationKind.Set on LwwRegister entries.",
                    nameof(entry)),
            MutationKind.Set => entry.Mode switch
            {
                LatticeMergeMode.LwwRegister => apply.ApplySetAsync(
                    entry.Key,
                    entry.Value!,
                    entry.Timestamp,
                    entry.OriginClusterId!,
                    sourceVectorClock: null,
                    entry.ExpiresAtTicks),
                LatticeMergeMode.OrSet => ApplyTypedDeltaAsync<OrSet>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.PnCounter => ApplyTypedDeltaAsync<PnCounter>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.VersionVector => ApplyTypedDeltaAsync<VersionVector>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.MvRegister => ApplyTypedDeltaAsync<MvRegister>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.OrMap => ApplyOrMapDeltaAsync(entry),
                LatticeMergeMode.Sequence => ApplyTypedDeltaAsync<Rga>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.OrFlag => ApplyTypedDeltaAsync<OrFlag>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.RwFlag => ApplyTypedDeltaAsync<RwFlag>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.GCounter => ApplyTypedDeltaAsync<GCounter>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.GSet => ApplyTypedDeltaAsync<GSet>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.RwSet => ApplyTypedDeltaAsync<RwSet>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.MaxRegister => ApplyTypedDeltaAsync<BoundedRegister>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                LatticeMergeMode.MinRegister => ApplyTypedDeltaAsync<BoundedRegister>(
                    entry,
                    static (state, other) => state.MergeFrom(other)),
                _ => throw new InvalidOperationException(
                    $"WalRecord on tree '{entry.TreeId}' carries unrecognised replication mode '{entry.Mode}' "
                    + "(value="
                    + ((int)entry.Mode).ToString(System.Globalization.CultureInfo.InvariantCulture)
                    + "). The receiver has no apply rule registered for this mode; in a future release such "
                    + "entries will be routed to a dead-letter queue."),
            },
            MutationKind.Delete => apply.ApplyDeleteAsync(
                entry.Key,
                entry.Timestamp,
                entry.OriginClusterId!,
                sourceVectorClock: null),
            _ => throw new InvalidOperationException(
                $"Unsupported point-apply op {entry.Op} for entry on tree '{entry.TreeId}'."),
        };
    }

    /// <summary>
    /// Routes an inbound saga prepare-phase entry through the
    /// receiver-side <see cref="IReplicationApplyGrain.ApplyPreparedSetAsync"/>
    /// or <see cref="IReplicationApplyGrain.ApplyPreparedDeleteAsync"/>
    /// seam. The seam wraps the per-key write in the same ambient
    /// context stack the source saga's prepare step would have produced
    /// (<see cref="LatticePreparedContext"/>, 
    /// <see cref="LatticeOriginContext"/>, <see cref="LatticeVectorClockContext"/>, 
    /// <see cref="LatticeHlcOverrideContext"/>, 
    /// <see cref="LatticeAtomicBatchContext"/>, and the request-scope
    /// transaction id) so the receiver leaf routes the entry into its
    /// per-tx pending bucket instead of the visible projection.
    /// </summary>
    private static Task ApplyPreparedPointAsync(IReplicationApplyGrain apply, WalRecord entry)
    {
        if (entry.TransactionId == Guid.Empty)
        {
            throw new ArgumentException(
                $"WalRecord on tree '{entry.TreeId}' carries IsPrepared=true but TransactionId=Guid.Empty; "
                + "saga prepare-phase entries must stamp the saga's transaction id so the receiver can "
                + "route the entry into the correct per-leaf pending-tx bucket.",
                nameof(entry));
        }

        if (entry.Op == MutationKind.Set)
        {
            if (entry.Value is null)
            {
                throw new ArgumentException(
                    "WalRecord.Value must be non-null for prepared MutationKind.Set.",
                    nameof(entry));
            }

            return ApplyPreparedValueAsync(apply, entry);
        }

        return apply.ApplyPreparedDeleteAsync(
            entry.Key,
            entry.Timestamp,
            entry.OriginClusterId!,
            sourceVectorClock: null,
            entry.TransactionId,
            entry.AtomicBatchSize,
            entry.AtomicBatchIndex);

        static async Task ApplyPreparedValueAsync(IReplicationApplyGrain apply, WalRecord entry)
        {
            // The peer's prepare says by which order its value replaces changes, and the copy here has to say the same.
            using var order = LatticeValueOrderContext.With(entry.Key, entry.ValueOrder);
            await apply.ApplyPreparedSetAsync(
                entry.Key,
                entry.Value!,
                entry.Timestamp,
                entry.OriginClusterId!,
                sourceVectorClock: null,
                entry.ExpiresAtTicks,
                entry.TransactionId,
                entry.AtomicBatchSize,
                entry.AtomicBatchIndex,
                // Carry the typed CRDT delta + merge mode so the receiver
                // folds the per-replica delta into its current visible state
                // on the saga's terminal commit instead of installing the
                // prepared LWW value verbatim. A null delta / LwwRegister mode
                // (the common case) keeps the byte-for-byte unchanged LWW path.
                entry.Delta,
                entry.ChangeKind);
        }
    }

    /// <summary>
    /// Routes an inbound saga terminal-mark record (TxCommit / TxAbort)
    /// through the receiver-side
    /// <see cref="IReplicationApplyGrain.ApplyTxTerminalAsync"/> seam.
    /// Resolves the source-side shard index from the typed
    /// <see cref="WalRecord.ShardIndex"/> slot, falling back to parsing
    /// <see cref="WalRecord.Key"/> for back-compat with pre-Option A WAL
    /// records authored before the typed slot was introduced.
    /// </summary>
    private static readonly IReadOnlyDictionary<string, long> EmptyStamps =
        new Dictionary<string, long>(StringComparer.Ordinal);

    private async Task ApplyTxTerminalCoreAsync(WalRecord entry, CancellationToken cancellationToken)
    {
        var apply = grainFactory.GetGrain<IReplicationApplyGrain>(entry.TreeId);
        var committed = entry.Op == MutationKind.TxCommit;

        int shardIndex;
        if (entry.ShardIndex > 0)
        {
            shardIndex = entry.ShardIndex;
        }
        else if (!string.IsNullOrEmpty(entry.Key)
            && int.TryParse(entry.Key, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var parsed)
            && parsed >= 0)
        {
            shardIndex = parsed;
        }
        else
        {
            throw new ArgumentException(
                $"WalRecord.Op={entry.Op} on tree '{entry.TreeId}' must carry a positive ShardIndex slot or a "
                + $"non-negative numeric Key (got Key='{entry.Key}', ShardIndex={entry.ShardIndex}).",
                nameof(entry));
        }

        if (entry.TransactionId == Guid.Empty)
        {
            throw new ArgumentException(
                $"WalRecord.Op={entry.Op} on tree '{entry.TreeId}' must carry a non-empty TransactionId so the "
                + "receiver can address the saga's per-tree TxRegistry mark.",
                nameof(entry));
        }

        // Cross-tree atomic write: scope the receiver barrier's wait set to the
        // participant trees that are actually replicated on THIS receiver. A
        // participant tree not replicated here is excluded, so the barrier
        // completes on the present subset (partial-replication batches are
        // valid). The current tree always received this terminal, so it is
        // replicated here and is always in the wait set.
        var crossTreeOperationId = string.IsNullOrEmpty(entry.CrossTreeOperationId)
            ? null
            : entry.CrossTreeOperationId;
        IReadOnlyList<string>? crossTreeWaitSet = null;
        if (crossTreeOperationId is not null)
        {
            var waitSet = new List<string> { entry.TreeId };
            if (entry.CrossTreeParticipants is { Count: > 0 } participants)
            {
                foreach (var participant in participants)
                {
                    if (string.Equals(participant, entry.TreeId, StringComparison.Ordinal)) continue;
                    if (IsTreeReplicatedHere(participant)) waitSet.Add(participant);
                }
            }
            crossTreeWaitSet = waitSet;

            // The decision stamps reach the barrier before the terminal does, so
            // the barrier compares its trees' imports with them from the moment
            // the terminal opens it (#4684).
            // The decision sequences and the full participant list, too: what the
            // barrier's tombstone is dropped against (#4733). Recorded for an
            // operation decided before stamping as well, so its tombstone can
            // still be dropped once the origin stores none of its decisions.
            await grainFactory.GetGrain<ILatticeCrossTreeReceiverGrain>(
                    LatticeCrossTreeReceiverGrain.ComputeKey(entry.OriginClusterId!, crossTreeOperationId))
                .RecordDecisionStampsAsync(
                    entry.CrossTreeDecisionStamps ?? EmptyStamps,
                    entry.CrossTreeDecisionSequences,
                    entry.CrossTreeParticipants);
        }

        await apply.ApplyTxTerminalAsync(
            entry.TransactionId,
            committed,
            shardIndex,
            entry.Timestamp,
            entry.OriginClusterId!,
            entry.AtomicShardCount,
            crossTreeOperationId,
            crossTreeWaitSet,
            cancellationToken);
    }

    /// <summary>
    /// Returns <c>true</c> when <paramref name="treeId"/> is opted into
    /// replication on this receiver. The canonical signal is the injected
    /// <see cref="ILatticeReplicationContext"/> (a non-null
    /// <see cref="ILatticeReplicationContext.ResolveMergeMode"/> result): the
    /// production context reports a merge mode for exactly the trees that are
    /// replicated here - delegating to the same per-tree resolver the shipper
    /// and change feed consult - so this agrees with the data plane, while a
    /// host that opts trees in through a custom resolver is honoured too.
    /// Falls back to the raw <see cref="LatticeReplicationOptions.ReplicatedTrees"/>
    /// map when no context was injected. Used to scope a cross-tree atomic
    /// write's receiver barrier to the participant trees present on this
    /// cluster.
    /// </summary>
    private bool IsTreeReplicatedHere(string treeId) =>
        _replicationContext?.ResolveMergeMode(treeId) is not null
        || options.Get(treeId).ReplicatedTrees?.ContainsKey(treeId) == true;

    /// <summary>
    /// Receiver-side inbound admission outcomes for the enrollment / merge-mode
    /// gate (issue #1267). The gate is the sole tree-scope authorization the
    /// data-apply path enforces beyond the core <c>ThrowIfSystemTree</c>
    /// reserved-prefix check, which does not cover the <c>sys-</c>-prefixed
    /// authorization / identity trees a cluster may deliberately keep
    /// cluster-local by not enrolling them.
    /// </summary>
    private enum InboundTreeAdmission
    {
        /// <summary>The entry's tree is enrolled here and its wire mode matches the local mode; apply it.</summary>
        Admit,

        /// <summary>The entry's tree is not enrolled for replication on this receiver; drop it.</summary>
        RejectNotReplicated,

        /// <summary>The entry's tree is enrolled but its peer-supplied wire mode disagrees with the local mode; dead-letter it.</summary>
        RejectModeMismatch,

        /// <summary>
        /// The receiver has no replication enrollment source wired at all (neither an
        /// injected <see cref="ILatticeReplicationContext"/> nor a
        /// <see cref="LatticeReplicationOptions.ReplicatedTrees"/> map), so the enrollment
        /// gate cannot be evaluated. Fail closed and drop the entry (like
        /// <see cref="RejectNotReplicated"/>, no dead-letter - the tree id is
        /// peer-controlled). Distinguished from <see cref="RejectNotReplicated"/> only so
        /// the drop can carry a one-time misconfiguration warning.
        /// </summary>
        RejectNoEnrollmentSource,
    }

    /// <summary>
    /// Classifies an inbound entry against the receiver's per-tree replication
    /// enrollment and merge-mode configuration. The check is the receiver-side
    /// hardening for issue #1267: a peer holding the mesh secret must not be
    /// able to write a tree this cluster kept cluster-local by not enrolling it
    /// (the peer-supplied <see cref="WalRecord.OriginClusterId"/> is
    /// unverified), nor override the merge algebra by supplying a different
    /// wire <see cref="WalRecord.Mode"/>.
    /// <para>
    /// The gate fails closed on ambiguity (issue #1398). A hand-built applier
    /// with neither an injected <see cref="ILatticeReplicationContext"/> nor a
    /// per-tree <see cref="LatticeReplicationOptions.ReplicatedTrees"/> map has
    /// no enrollment signal, so the gate cannot be evaluated and the entry is
    /// dropped (<see cref="InboundTreeAdmission.RejectNoEnrollmentSource"/>)
    /// rather than admitted. Production always registers
    /// <c>ConfiguredLatticeReplicationContext</c>, so <c>hasEnrollmentSource</c>
    /// is always <see langword="true"/> there and this arm is unreachable; a
    /// tree enabled at runtime via replication control resolves through the same
    /// context (its resolver reports the live mode) and is admitted on the
    /// normal enrolled path. The lookup is a single cached dictionary read (no
    /// per-entry allocation): <see cref="ILatticeReplicationContext.ResolveMergeMode"/>
    /// is cache-backed and <see cref="IOptionsMonitor{TOptions}.Get"/> returns
    /// a cached options instance.
    /// </para>
    /// </summary>
    private InboundTreeAdmission ClassifyInboundTree(in WalRecord entry)
    {
        var localMode = ResolveLocalMergeMode(entry.TreeId, out var hasEnrollmentSource);
        if (!hasEnrollmentSource)
        {
            return InboundTreeAdmission.RejectNoEnrollmentSource;
        }

        if (localMode is null)
        {
            return InboundTreeAdmission.RejectNotReplicated;
        }

        return entry.Mode == localMode.Value
            ? InboundTreeAdmission.Admit
            : InboundTreeAdmission.RejectModeMismatch;
    }

    /// <summary>
    /// Resolves the merge mode this receiver applies to <paramref name="treeId"/>,
    /// preferring the injected <see cref="ILatticeReplicationContext"/> (the
    /// same per-tree resolver the shipper, change feed, and bootstrap path
    /// consult) and falling back to the raw
    /// <see cref="LatticeReplicationOptions.ReplicatedTrees"/> map when no
    /// context was injected. <paramref name="hasEnrollmentSource"/> reports
    /// whether any enrollment configuration was available at all: when both the
    /// context and the map are absent the applier cannot enforce the gate and
    /// the caller fails closed, dropping the entry (issue #1398). Returns
    /// <c>null</c> for a tree that has an enrollment source but is not enrolled.
    /// The rule lives in <see cref="ReplicationInboundAdmission"/>, which inbound
    /// contact attribution consults too.
    /// </summary>
    private LatticeMergeMode? ResolveLocalMergeMode(string treeId, out bool hasEnrollmentSource) =>
        ReplicationInboundAdmission.ResolveLocalMergeMode(_replicationContext, options, treeId, out hasEnrollmentSource);

    /// <summary>
    /// Awaits a dead-letter enqueue and reports whether it parked the entry:
    /// <see langword="false"/> when the queue is full (#4603), in which case the
    /// caller must keep the entry unacknowledged (defer it) rather than drop it.
    /// </summary>
    private async Task<bool> TryDeadLetterAsync(WalRecord entry, Task enqueue)
    {
        try
        {
            await enqueue.ConfigureAwait(false);
            RecordDeadLetterFull(entry, full: false);
            return true;
        }
        catch (ReplicationDeadLetterQueueFullException)
        {
            RecordDeadLetterFull(entry, full: true);
            return false;
        }
    }

    /// <summary>
    /// Marks (or clears) the inbound link of <paramref name="entry"/> as stalled
    /// on a full dead-letter queue (#4603), so the peer-status read path reports
    /// it as stalled rather than quiet while its entries are deferred. Only an
    /// existing inbound row is updated.
    /// </summary>
    private void RecordDeadLetterFull(WalRecord entry, bool full)
    {
        if (_peerStats is null || string.IsNullOrEmpty(entry.TreeId) || string.IsNullOrEmpty(entry.OriginClusterId))
        {
            return;
        }

        _peerStats.RecordDeadLetterFull(
            entry.TreeId,
            entry.OriginClusterId,
            ReplicationContactDirection.Inbound,
            full ? DateTimeOffset.UtcNow : null);
    }

    /// <summary>
    /// Dead-letters an inbound entry the receiver-side merge-mode gate rejected
    /// because its peer-supplied <see cref="WalRecord.Mode"/> disagreed with
    /// the locally resolved mode for its tree. Only reached on the rejection
    /// path (an enrolled tree shipped a mismatched mode), so the interpolated
    /// diagnostic string is not on any steady-state hot path. The tree is
    /// enrolled and therefore bounded, so parking the entry cannot be used to
    /// spawn unbounded dead-letter-queue activations.
    /// </summary>
    private Task DeadLetterModeMismatchAsync(
        WalRecord entry,
        LatticeMergeMode expected,
        CancellationToken cancellationToken)
    {
        var dlq = grainFactory.GetGrain<IReplicationDeadLetterGrain>(entry.TreeId);
        return EnqueueDeadLetterAsync(
            dlq,
            entry,
            failureReason: $"Inbound replication entry for tree '{entry.TreeId}' declared merge mode "
                + $"'{entry.Mode}' but the receiver resolves this tree to '{expected}'; the entry was "
                + "rejected so a peer cannot override the local merge algebra via the wire mode field.",
            retryCount: 0,
            reasonTag: LatticeReplicationMetrics.ReasonModeMismatch,
            cancellationToken,
            ReplicationSourceLineageScope.CurrentAuthenticatedSenderClusterId,
            ReplicationSourceLineageScope.Current);
    }

    /// <summary>
    /// Dead-letters an inbound entry the receiver-side tenant-isolation gate
    /// (issue #1633) refused because its tree id names a non-existent tenant, or a
    /// tenant not resident in this serving region. Only reached on the rejection
    /// path, so the interpolated diagnostic string is not on any steady-state hot
    /// path. The tree is enrolled and therefore bounded, so parking the entry cannot
    /// be used to spawn unbounded dead-letter-queue activations. The owning tenant is
    /// derived from the tree id alone, never from a wire-supplied field.
    /// </summary>
    private Task DeadLetterTenantIsolationAsync(
        WalRecord entry,
        ReplicationTenantIsolationDecision decision,
        CancellationToken cancellationToken)
    {
        var (reasonTag, failureReason) = decision switch
        {
            ReplicationTenantIsolationDecision.RejectSourceNotResident =>
                (LatticeReplicationMetrics.ReasonTenantSourceNotResident,
                    $"Inbound replicated write for tree '{entry.TreeId}' was delivered by a region that is "
                    + "not resident for the tenant; the write was refused regardless of its original record lineage."),
            ReplicationTenantIsolationDecision.RejectMissingSourceIdentity =>
                (LatticeReplicationMetrics.ReasonMissingSourceIdentity,
                    $"Inbound replicated write for tree '{entry.TreeId}' had no authenticated direct-sender "
                    + "identity; the write was refused because tenant source residency could not be verified."),
            ReplicationTenantIsolationDecision.RejectOutOfRegion =>
                (LatticeReplicationMetrics.ReasonTenantOffline,
                    $"Inbound replicated write for tree '{entry.TreeId}' targets a tenant that is not "
                    + "resident in the region serving this receiver; the write was refused so it cannot "
                    + "land in a region outside the tenant's residency set."),
            ReplicationTenantIsolationDecision.RejectSuspendedTenant =>
                (LatticeReplicationMetrics.ReasonSuspendedTenant,
                    $"Inbound replicated write for tree '{entry.TreeId}' targets a tenant that exists but "
                    + "is not active on this receiver; the write was refused so an administrative suspension "
                    + "binds the replication apply path as well as the authoring path."),
            _ =>
                (LatticeReplicationMetrics.ReasonForeignTenant,
                    $"Inbound replicated write for tree '{entry.TreeId}' targets a tenant that does not "
                    + "exist on this receiver; the write was refused so a peer cannot create or smuggle "
                    + "into a foreign or non-existent tenant."),
        };

        var dlq = grainFactory.GetGrain<IReplicationDeadLetterGrain>(entry.TreeId);
        return EnqueueDeadLetterAsync(
            dlq,
            entry,
            failureReason: failureReason,
            retryCount: 0,
            reasonTag: reasonTag,
            cancellationToken,
            ReplicationSourceLineageScope.CurrentAuthenticatedSenderClusterId,
            ReplicationSourceLineageScope.Current);
    }

    private static Task EnqueueDeadLetterAsync(
        IReplicationDeadLetterGrain deadLetters,
        WalRecord entry,
        string failureReason,
        int retryCount,
        string reasonTag,
        CancellationToken cancellationToken,
        string? authenticatedSenderClusterId,
        ReplicationSourceLineageStamp? sourceLineage)
    {
        return string.IsNullOrWhiteSpace(authenticatedSenderClusterId)
            ? deadLetters.EnqueueAsync(entry, failureReason, retryCount, reasonTag, cancellationToken, sourceLineage)
            : deadLetters.EnqueueAuthenticatedAsync(
                entry,
                failureReason,
                retryCount,
                reasonTag,
                cancellationToken,
                authenticatedSenderClusterId,
                sourceLineage);
    }


    /// <summary>
    /// CAS retry budget for the read-merge-write loop used by typed CRDT
    /// delta applies (<see cref="LatticeMergeMode.OrSet"/>,
    /// <see cref="LatticeMergeMode.PnCounter"/>, <see cref="LatticeMergeMode.VersionVector"/>,
    /// <see cref="LatticeMergeMode.MvRegister"/>).
    /// Mirrors the budget the typed accessors (<see cref="OrSetAccessor.DefaultMaxAttempts"/>,
    /// <see cref="PnCounterAccessor.DefaultMaxAttempts"/>,
    /// <see cref="VersionVectorAccessor.DefaultMaxAttempts"/>,
    /// <see cref="MvRegisterAccessor{T}.DefaultMaxAttempts"/>) use for the
    /// authoring side, so a typical fan-in matches.
    /// </summary>
    private const int StateMergeMaxAttempts = 16;

    /// <summary>
    /// Whether a full-state install is finished: the value was applied, or the
    /// write interceptor diverted it (issue #5265). A diverted value was refused,
    /// not lost to a concurrent writer, so it is not retried: under strict ingest
    /// it is dead-lettered exactly once and the apply completes, and the
    /// compare-and-swap loop keeps retrying a genuine version miss only.
    /// </summary>
    private static bool IsSettled(ReplicationConditionalSetOutcome outcome) =>
        outcome is ReplicationConditionalSetOutcome.Applied or ReplicationConditionalSetOutcome.Diverted;

    /// <summary>
    /// Routes an inbound CRDT-mode <see cref="MutationKind.Set"/> entry
    /// through the appropriate receive path based on whether the entry
    /// carries a typed <see cref="WalRecord.Delta"/>.
    /// <para>
    /// <b>Steady-state incremental path (Delta present).</b> The producer
    /// authored a typed delta into <see cref="WalRecord.Delta"/>. The
    /// receiver forwards the delta verbatim through the same
    /// <see cref="IReplicationApplyGrain.ApplyCrdtDeltaManyAsync"/> grain
    /// seam the batch path uses (<see cref="ApplyCrdtDeltaThroughGrainAsync"/>),
    /// so the merged write is recorded as a <c>CrdtDelta</c> with member
    /// changes plus the source <see cref="WalRecord.OriginClusterId"/> -
    /// identical history fidelity to a locally-authored CRDT write -
    /// rather than the full-value <see cref="MutationKind.Set"/> the old
    /// read-merge-write fold produced. The state-merge
    /// <paramref name="mergeState"/> is unused on this path.
    /// </para>
    /// <para>
    /// <b>Bootstrap committed-projection path (Delta absent).</b> A
    /// bootstrap snapshot compacts the sender's WAL into committed state,
    /// so the per-delta causal records the steady-state path relies on
    /// are gone; each committed row carries the full CRDT state in
    /// <see cref="WalRecord.Value"/> with <see cref="WalRecord.Delta"/>
    /// null. The receiver deserialises <c>Value</c> as the full state and
    /// folds it into its existing state via the state-based CRDT merge
    /// <paramref name="mergeState"/> (a commutative, associative,
    /// idempotent join that preserves both the receiver's concurrent
    /// local contributions and the sender's observed-remove history). See
    /// <see cref="ApplyFullStateMergeAsync{TState}"/>. Bootstrap rows have
    /// no per-delta shape, so they stay full-state <c>Set</c>.
    /// </para>
    /// </summary>
    private Task ApplyTypedDeltaAsync<TState>(
        WalRecord entry,
        Action<TState, TState> mergeState)
        where TState : class
    {
        if (entry.Delta is null)
        {
            return ApplyFullStateMergeAsync(entry, mergeState);
        }

        return ApplyCrdtDeltaThroughGrainAsync(entry);
    }

    /// <summary>
    /// Forwards a steady-state delta-carrying CRDT entry through the public
    /// <see cref="Orleans.Lattice.ILattice.ApplyCrdtDeltaAsync(string, Orleans.Lattice.LatticeMergeMode, byte[], System.Threading.CancellationToken)"/> seam - the same path a
    /// locally-authored CRDT write takes - so the receiver records a
    /// <c>CrdtDelta</c> revision (member changes + origin) instead of
    /// flattening the merge to a full-value <see cref="MutationKind.Set"/>.
    /// The remote origin is stamped via an ambient
    /// <see cref="LatticeOriginContext"/> scope so the receiver's commit-time
    /// observer publishes the foreign origin and the producer's ship loop
    /// filters the entry back out; the merge point gets a fresh local HLC,
    /// matching the legacy read-merge-write semantics, so an older-clocked
    /// remote delta still folds (CRDT joins are commutative) rather than
    /// being dropped by a stamp gate. Allocations are one origin-scope token;
    /// this per-entry path is the off-batch fallback so the steady-state hot
    /// path stays on the folded batch seam.
    /// </summary>
    private async Task ApplyCrdtDeltaThroughGrainAsync(WalRecord entry)
    {
        var apply = grainFactory.GetGrain<IReplicationApplyGrain>(entry.TreeId);
        using var scope = LatticeOriginContext.With(entry.OriginClusterId);
        // Carry the record's absolute per-entry expiry so a TTL'd CRDT write
        // expires on this replica too. The expiry rides the same origin-scoped,
        // receiver-advances-clock semantics as the non-expiry per-entry path;
        // it is applied verbatim (never re-resolved from a relative TTL) under
        // the max-absolute-ticks join. Durable entries carry ExpiresAtTicks == 0.
        await apply.ApplyCrdtDeltaWithExpiryAsync(entry.Key, entry.Mode, entry.Delta!, entry.ExpiresAtTicks).ConfigureAwait(true);
    }

    /// <summary>
    /// Applies a bootstrap committed-projection CRDT row that carries the
    /// full CRDT state in <see cref="WalRecord.Value"/> and no typed
    /// <see cref="WalRecord.Delta"/>. The full state is deserialised once
    /// and folded into the receiver's existing state via the state-based
    /// CRDT merge <paramref name="mergeState"/> under the same optimistic-
    /// concurrency CAS loop as the typed-delta path. When the key is
    /// absent on the receiver - the common case after a fall-off-WAL
    /// resync wiped the projection - the incoming <c>Value</c> bytes are
    /// installed verbatim (they are already the canonical serialisation of
    /// the full state), avoiding a needless deserialise/merge/serialise
    /// round-trip. A CRDT-mode <see cref="MutationKind.Set"/> with both
    /// <c>Delta</c> and <c>Value</c> null is malformed and faults.
    /// </summary>
    private async Task ApplyFullStateMergeAsync<TState>(
        WalRecord entry,
        Action<TState, TState> mergeState)
        where TState : class
    {
        if (entry.Value is null)
        {
            throw new ArgumentException(
                $"WalRecord for {entry.Mode} apply on tree '{entry.TreeId}', key '{entry.Key}' carries "
                + "neither a typed Delta nor a full-state Value. A CRDT-mode Set must carry a typed Delta "
                + "(steady-state incremental path) or a full-state Value (bootstrap committed-projection "
                + "path); an entry with both absent is malformed.",
                nameof(entry));
        }

        // Local state is read through the apply seam, never through
        // ILattice.GetWithVersionAsync: the public surface runs the read-path
        // value decoder, so folding its output and writing the fold back would
        // strip the per-value schema envelope off the stored row and make the
        // storage form of a key depend on whether it pre-existed the merge
        // (issue #2813). The write is the apply seam's version-conditioned set,
        // which runs the same gated write path as ILattice.SetIfVersionAsync but
        // tells a diverted value apart from a version miss (issue #5265). Both
        // halves route as a replication apply (issue #5294), so they resolve the
        // same copy - a held bootstrap copy during a hold - and the copy receive
        // fence refuses either with CopyReceiveFencedException, which ApplyAsync
        // defers as on every other replicated path.
        var apply = grainFactory.GetGrain<IReplicationApplyGrain>(entry.TreeId);
        var stateSerializer = JsonLatticeSerializer<TState>.Default;
        var incoming = stateSerializer.Deserialize(entry.Value);

        using var scope = LatticeOriginContext.With(entry.OriginClusterId);

        for (var attempt = 0; attempt < StateMergeMaxAttempts; attempt++)
        {
            var versioned = await apply.ReadStoredForApplyAsync(entry.Key);
            if (versioned.Value is null)
            {
                if (IsSettled(await apply.ApplySetIfVersionAsync(entry.Key, entry.Value, versioned.Version)))
                {
                    return;
                }

                continue;
            }

            var existing = stateSerializer.Deserialize(versioned.Value);
            mergeState(existing, incoming);
            var bytes = stateSerializer.Serialize(existing);
            if (IsSettled(await apply.ApplySetIfVersionAsync(entry.Key, bytes, versioned.Version)))
            {
                return;
            }
        }

        throw new InvalidOperationException(
            $"Replication full-state-merge CAS budget exhausted after {StateMergeMaxAttempts} attempts on "
            + $"tree '{entry.TreeId}', key '{entry.Key}', mode '{entry.Mode}'. The receiver could not install "
            + "the merged state under optimistic concurrency; reduce contention on this key or increase the "
            + "budget in a future configuration knob.");
    }

    /// <summary>
    /// Routes an inbound <see cref="LatticeMergeMode.OrMap"/> entry through
    /// the registered <see cref="CrdtShape"/> for the entry's
    /// tree. The wire shape is generic over <c>(TKey, TValue)</c>, so the
    /// receiver cannot statically pick a deserialiser; the host registers
    /// the concrete pair via
    /// <see cref="LatticeServiceCollectionExtensions.AddOrMapShape{TKey, TValue}(ISiloBuilder, string)"/>
    /// before silo start, and this method looks the descriptor up by tree
    /// id and delegates to it. A tree configured for
    /// <see cref="LatticeMergeMode.OrMap"/> with no registered shape faults
    /// the apply so the misconfiguration is surfaced rather than silently
    /// dropping the entry.
    /// </summary>
    private async Task ApplyOrMapDeltaAsync(WalRecord entry)
    {
        var shape = crdtShapes?.TryGet(entry.TreeId, LatticeMergeMode.OrMap)
            ?? throw new InvalidOperationException(
                $"Tree '{entry.TreeId}' is configured for LatticeMergeMode.OrMap but no "
                + "CrdtShape is registered with the receiver. Call "
                + "siloBuilder.AddOrMapShape<TKey, TValue>(\"" + entry.TreeId + "\") on the "
                + "service collection before silo start so the receiver can deserialise the generic delta.");

        // Bootstrap committed-projection rows carry the full OrMap state in
        // Value with no typed Delta. Fold the full state into the
        // receiver's existing state via the shape's state-based merge,
        // mirroring the typed-delta path's CAS loop. The steady-state
        // incremental path (Delta present) is unchanged.
        if (entry.Delta is null)
        {
            await ApplyOrMapFullStateMergeAsync(entry, shape).ConfigureAwait(true);
            return;
        }

        // Steady-state delta-present OrMap entry: forward the delta verbatim
        // through the CrdtDelta grain seam so the receiver records member
        // changes + origin, identical to the typed-delta modes and to a
        // locally-authored OrMap write. The shape lookup above still runs so
        // an OrMap tree with no registered (TKey, TValue) shape faults here
        // rather than silently deferring the misconfiguration to the grain.
        await ApplyCrdtDeltaThroughGrainAsync(entry).ConfigureAwait(true);
    }

    /// <summary>
    /// Applies a bootstrap committed-projection <see cref="LatticeMergeMode.OrMap"/>
    /// row whose <see cref="WalRecord.Value"/> carries the full OrMap
    /// state and whose <see cref="WalRecord.Delta"/> is null. Mirrors
    /// <see cref="ApplyFullStateMergeAsync{TState}"/> but goes through the
    /// registered generic <see cref="CrdtShape"/> because the receiver
    /// cannot statically pick a (TKey, TValue) deserialiser.
    /// </summary>
    private async Task ApplyOrMapFullStateMergeAsync(WalRecord entry, CrdtShape shape)
    {
        if (entry.Value is null)
        {
            throw new ArgumentException(
                $"WalRecord for OrMap apply on tree '{entry.TreeId}', key '{entry.Key}' carries neither a "
                + "typed Delta nor a full-state Value. A CRDT-mode Set must carry a typed Delta (steady-state "
                + "incremental path) or a full-state Value (bootstrap committed-projection path); an entry "
                + "with both absent is malformed.",
                nameof(entry));
        }

        // See ApplyFullStateMergeAsync: local state is read through the apply
        // seam so the fold sees the stored (enveloped) form and the write-back
        // preserves it (issue #2813), the write tells a diverted value apart
        // from a version miss (issue #5265), and both halves route as a
        // replication apply under the copy receive fence (issue #5294).
        var apply = grainFactory.GetGrain<IReplicationApplyGrain>(entry.TreeId);
        var incoming = shape.DeserializeState(entry.Value);

        using var scope = LatticeOriginContext.With(entry.OriginClusterId);

        for (var attempt = 0; attempt < StateMergeMaxAttempts; attempt++)
        {
            var versioned = await apply.ReadStoredForApplyAsync(entry.Key);
            if (versioned.Value is null)
            {
                if (IsSettled(await apply.ApplySetIfVersionAsync(entry.Key, entry.Value, versioned.Version)))
                {
                    return;
                }

                continue;
            }

            var existing = shape.DeserializeState(versioned.Value);
            shape.MergeStates(existing, incoming);
            var bytes = shape.SerializeState(existing);
            if (IsSettled(await apply.ApplySetIfVersionAsync(entry.Key, bytes, versioned.Version)))
            {
                return;
            }
        }

        throw new InvalidOperationException(
            $"Replication OrMap full-state-merge CAS budget exhausted after {StateMergeMaxAttempts} attempts "
            + $"on tree '{entry.TreeId}', key '{entry.Key}'. The receiver could not install the merged state "
            + "under optimistic concurrency; reduce contention on this key or increase the budget in a future "
            + "configuration knob.");
    }

    private Task ApplyRangeAsync(WalRecord entry, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (entry.EndExclusiveKey is null)
        {
            throw new ArgumentException(
                "WalRecord.EndExclusiveKey must be non-null for MutationKind.DeleteRange.",
                nameof(entry));
        }

        var apply = grainFactory.GetGrain<IReplicationApplyGrain>(entry.TreeId);
        // Pass entry.Timestamp through verbatim: producers stamp the
        // range-delete issue HLC into this slot via
        // ShardRootGrain.PublishDeleteRangeAsync; receivers pin every
        // per-leaf tombstone to this HLC on the apply seam so the
        // cross-origin LWW invariant is preserved. Legacy entries
        // persisted before this invariant was enforced carry
        // HybridLogicalClock.Zero; the apply seam detects the sentinel
        // and falls back to fresh-local-HLC stamping for back-compat.
        return apply.ApplyDeleteRangeAsync(
            entry.Key,
            entry.EndExclusiveKey,
            entry.Timestamp,
            entry.OriginClusterId!,
            sourceVectorClock: null,
            // A predicate-filtered range delete ships the explicit matched key
            // set; the receiver tombstones exactly those keys rather than
            // re-deriving membership from the range bounds. Null for an
            // unconditional range delete.
            explicitMatchedKeys: entry.MatchedKeys);
    }

    private IReplicationHighWaterMarkGrain GetHwmGrain(string treeId) =>
        grainFactory.GetGrain<IReplicationHighWaterMarkGrain>(treeId);

    /// <summary>
    /// Records the receiver-side replication-lag sample for a successfully
    /// applied point operation. Lag is computed as
    /// <c>now - entry.Timestamp.WallClockTicks</c> in milliseconds and
    /// clamped at zero - a future-dated source HLC (the producing cluster's
    /// wall clock leads the receiver's) reports as <c>0</c> rather than a
    /// negative sample, which would corrupt downstream histograms.
    /// </summary>
    private static void RecordApplyLag(WalRecord entry)
    {
        var sourceTicks = entry.Timestamp.WallClockTicks;
        if (sourceTicks <= 0)
        {
            // Source HLC was never stamped (HybridLogicalClock.Zero or a
            // pathological negative). Reporting "now - 0" would publish
            // a garbage multi-decade lag value; skip the sample instead.
            return;
        }

        var deltaTicks = DateTime.UtcNow.Ticks - sourceTicks;
        if (deltaTicks < 0)
        {
            deltaTicks = 0;
        }

        var ms = deltaTicks / (double)TimeSpan.TicksPerMillisecond;
        LatticeReplicationMetrics.ApplyLag.Record(
            ms,
            new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagTree, entry.TreeId),
            new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagPeer, entry.OriginClusterId ?? string.Empty),
            LatticeTenantLabel.ForTree(entry.TreeId));
    }

    /// <summary>
    /// Updates the per-<c>(treeId, originClusterId)</c> highest-applied
    /// source-HLC tracker for a successfully applied point operation
    /// and increments
    /// <see cref="LatticeReplicationMetrics.ApplyFifoViolations"/> when
    /// the entry's HLC is strictly less than the recorded maximum - an
    /// observability-only signal of out-of-order arrival, which the
    /// interleaved per-leaf HLC streams of one origin produce routinely. The
    /// recorded value is the pointwise max so an out-of-order apply never
    /// downgrades the tracker.
    /// </summary>
    private void RecordFifoState(WalRecord entry)
    {
        // Skip range deletes (one HLC covers a range rather than a point write)
        // and entries with a missing origin (defensive - the caller-side guard rejects empty origins
        // before we get here).
        if (entry.Op == MutationKind.DeleteRange || string.IsNullOrEmpty(entry.OriginClusterId))
        {
            return;
        }

        var key = (entry.TreeId, entry.OriginClusterId!);
        var ts = entry.Timestamp;

        // Allocation-free CAS loop: avoids the closure that an
        // AddOrUpdate factory would capture per call. Under steady-state
        // monotonic delivery the loop runs exactly once.
        while (true)
        {
            if (!_lastAppliedSourceHlc.TryGetValue(key, out var existing))
            {
                if (_lastAppliedSourceHlc.TryAdd(key, ts))
                {
                    return;
                }
                continue;
            }

            if (ts < existing)
            {
                // Strictly out-of-order: surface the regression and
                // keep the existing (higher) recorded HLC so a future
                // monotonic delivery is compared against the true
                // pointwise max.
                LatticeReplicationMetrics.ApplyFifoViolations.Add(
                    1,
                    new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagTree, entry.TreeId),
                    new KeyValuePair<string, object?>(LatticeReplicationMetrics.TagOrigin, entry.OriginClusterId!),
                    LatticeTenantLabel.ForTree(entry.TreeId));
                return;
            }

            if (ts == existing || _lastAppliedSourceHlc.TryUpdate(key, ts, existing))
            {
                return;
            }
        }
    }
}
