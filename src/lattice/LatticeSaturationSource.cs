namespace Orleans.Lattice;

/// <summary>
/// Which admission seam refused an operation with a
/// <see cref="LatticeSaturatedException"/>. Several independent seams raise the
/// same exception type because they share one operational meaning - "this
/// tree's storage layer is back-pressured; the operation was refused" - and a
/// second type carrying the same caller contract would only fragment the catch
/// sites that already honour it.
/// <para>
/// The shared type is right for the <em>contract</em> and insufficient for
/// <em>policy</em>, which is why this discriminator exists. The seams differ on
/// the one question an automatic retry has to answer - whether the refused
/// caller did any work before it was refused - and they differ in opposite
/// directions:
/// </para>
/// <list type="bullet">
///   <item><description><see cref="ReplayPermitAdmission"/> refuses
///   <b>before</b> the caller waits for anything or touches storage, so a
///   retry costs one more admission test against a queue that may since have
///   drained.</description></item>
///   <item><description><see cref="WalAdmission"/>,
///   <see cref="AtomicWriteSaga"/>, <see cref="SetManyFanOut"/> and
///   <see cref="SetManyEnvelope"/> refuse <b>after</b> a wait budget has
///   already elapsed - against a tree that has just reported it is saturated
///   or, for the SetMany seams, against branches or an envelope that have not
///   settled - so a retry re-offers the same work into the regime that refused
///   it and the feedback is positive.</description></item>
///   <item><description><see cref="SnapshotCursorOpen"/> refuses before any
///   work too, but as deliberate load shedding of an expensive capture on a
///   saturated tree, so an automatic retry defeats the shed rather than costing
///   one admission test.</description></item>
///   <item><description><see cref="TxRegistryCapacity"/> also refuses before
///   any work. The refusing registry's capacity returns only as its retention
///   window elapses, so with one registry shard (the default) an immediate
///   retry is safe but pointless; with
///   <see cref="LatticeOptions.TxRegistryShardCount"/> above one the retry
///   mints a fresh transaction id routed to a uniformly chosen shard, which
///   may have capacity.</description></item>
///   <item><description><see cref="WalStorageFault"/> is not an admission
///   refusal at all: a transient storage fault failed a write the provider had
///   already been asked to make, so its outcome is unknown and the write may
///   have landed. Back off, then retry an idempotent write.</description></item>
///   <item><description><see cref="WalShardRefusal"/> refuses appends the WAL
///   shard never handed to the store, so nothing was written; back off briefly,
///   then retry.</description></item>
/// </list>
/// <para>
/// Retrying the wrong member is therefore not merely wasteful, it amplifies:
/// issue #3348 was precisely a generic handler treating a
/// <see cref="WalAdmission"/> refusal as retryable and re-fanning an entire
/// batch across every shard of a saturated tree. A caller choosing a retry
/// policy must branch on this value rather than on the exception type alone.
/// </para>
/// <para>
/// Every refusal is also counted on
/// <c>orleans.lattice.saturation.refusals</c>, tagged <c>source</c> with the
/// snake_case form of this value (for example <c>replay_permit_admission</c>),
/// so a refusal rate can be attributed to its seam without reading logs
/// (issue #3761).
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.LatticeSaturationSource)]
[InstrumentedEnum(
    typeof(LatticeMetrics),
    LatticeMetrics.SaturationRefusalsName,
    LatticeMetrics.TagSaturationSource)]
public enum LatticeSaturationSource
{
    /// <summary>
    /// The refusing seam was not recorded. Carried by the constructors that
    /// take no source - including the framework-contract parameterless
    /// overload - and by any exception deserialised from a host that predates
    /// source attribution. Treat as <b>not</b> automatically retryable: it is
    /// the conservative reading, because nine of the ten known seams are not
    /// automatically retryable and an unattributed refusal could be any of them.
    /// </summary>
    Unspecified = 0,

    /// <summary>
    /// The WAL writer's pre-admission saturation refusal, raised before an
    /// append enters its partition's admission semaphore when the saturation
    /// verdict for that <b>partition</b> stays
    /// <see cref="WalSaturationState.Saturated"/> past the wait the append is
    /// allowed: <see cref="LatticeOptions.WalAdmissionSaturationWaitBudget"/>,
    /// shortened to whatever remains of the enclosing call's
    /// <see cref="LatticeOptions.WalAdmissionSaturationCallBudget"/> share. The
    /// verdict is partition-scoped, so one saturated partition does not refuse
    /// appends routed to its siblings; it falls back to the tree-wide verdict only
    /// when the registered saturation signal cannot answer per partition. Every
    /// tree-wide saturation input still reaches every partition's verdict.
    /// <para>
    /// <b>Not automatically retryable.</b> The wait budget has already been
    /// spent, so a retry is a second full attempt at work the tree just
    /// declined. On a batch write it re-offers every entry across every shard;
    /// see issue #3348.
    /// </para>
    /// <para>
    /// The writer also reports its admission deadline under this source (issue
    /// #6865): an append that waited <see cref="LatticeOptions.WalAppendDispatchTimeout"/>
    /// for a free slot in its partition's pending-append tracker and got none. It
    /// was never dispatched, so nothing was written, and the deadline's
    /// <see cref="TimeoutException"/> is the inner exception.
    /// </para>
    /// </summary>
    WalAdmission = 1,

    /// <summary>
    /// The atomic-write saga coordinator's caller-facing refusal, raised when
    /// <c>AtomicWriteGrain.QuiesceOnSaturatedAsync</c> exhausts its quiesce
    /// budget and the saga declines to dispatch into a still-saturated tree.
    /// <para>
    /// <b>Not automatically retryable.</b> The saga refuses precisely to avoid
    /// re-issuing the same RowKeys into a back-pressured storage account, which
    /// amplifies the 409-Conflict burst. An automatic retry would reinstate the
    /// amplification the refusal exists to prevent.
    /// </para>
    /// </summary>
    AtomicWriteSaga = 2,

    /// <summary>
    /// The snapshot-cursor read-admission refusal from
    /// <c>LatticeGrain.OpenSnapshotCursorAsync</c>, raised when
    /// <see cref="LatticeOptions.ShedSnapshotOpensWhenSaturated"/> is enabled
    /// and the tree is saturated at the open.
    /// <para>
    /// <b>Not automatically retryable.</b> This is deliberate load shedding of
    /// a heavy per-shard baseline capture; retrying it automatically defeats
    /// the shed and re-fans the scan storm onto shard roots already collapsing
    /// under write back-pressure.
    /// </para>
    /// </summary>
    SnapshotCursorOpen = 3,

    /// <summary>
    /// The WAL replay permit admission refusal from
    /// <c>BPlusLeafGrain.AcquireReplayPermitAsync</c>, raised when the admitted
    /// waiter count already meets the bound derived from
    /// <see cref="LatticeOptions.WalReplayPermitQueueDepthPerPermit"/> (issue
    /// #3284) <b>and</b> the queue is failing to drain within
    /// <see cref="LatticeOptions.WalReplayPermitMaxQueueWait"/> (issue #3290).
    /// <para>
    /// <b>Automatically retryable, and it is the only member that is.</b> The
    /// refusal is raised before the activation waits for anything, so the
    /// refused caller has done no work and holds no permit: a retry costs one
    /// further admission test rather than a repeat of the operation. It is also
    /// the member that most needs one, because the refusal aborts a grain
    /// <em>activation</em>, and an activation that fails has no queue to park
    /// on and no interposed policy of its own - without a caller-side retry the
    /// bound does not shed the request, it fails it (issue #3294).
    /// </para>
    /// <para>
    /// A retry must be bounded and jittered. Refusals at this seam are
    /// correlated by construction - the callers were refused by one gate at one
    /// moment - so an unjittered retry re-converges them into the thundering
    /// herd that issue #3284 removed.
    /// </para>
    /// <para>
    /// A background starvation drive refused a replay permit is counted under
    /// this source on <c>orleans.lattice.saturation.refusals</c> but is not
    /// raised: it returns the <c>AdmissionRefused</c> drive verdict instead
    /// (issue #3761).
    /// </para>
    /// </summary>
    ReplayPermitAdmission = 4,

    /// <summary>
    /// The scatter-gather fan-out refusal from
    /// <c>LatticeGrain.SetManyAsyncCore</c>, raised when a batch write's
    /// per-shard fan-out has not settled within
    /// <see cref="LatticeOptions.SetManyFanOutBudget"/>.
    /// <para>
    /// This seam exists because a fan-out that awaits every branch pays the
    /// slowest branch rather than the typical one, so its duration tracks the
    /// branch p(1 - 1/N) quantile rather than the branch median. Issue #3348
    /// measured exactly that: at eight silos the leaf-RPC median <em>improved</em>
    /// to 386 ms while the 99th percentile degraded to 94 s, and the fan-out
    /// duration tracked the tail, not the median. Every other seam in this
    /// enumeration refuses a caller that a gate declined; this one refuses a
    /// caller that nothing declined and that would simply have waited.
    /// </para>
    /// <para>
    /// <b>Not automatically retryable.</b> The budget has already been spent
    /// against a tree whose branches are not settling, so an immediate retry
    /// re-fans the whole batch into that same regime - the amplification
    /// <see cref="WalAdmission"/> documents, reached by a different route. The
    /// caller honours the documented contract instead: back off, then retry.
    /// </para>
    /// <para>
    /// <b>The refusal does not roll anything back</b>, because
    /// <c>SetManyAsync</c> is not atomic across shards. Branches that had
    /// already committed stay committed and branches still in flight are left
    /// to run to completion, so the durable outcome is exactly the one the
    /// unbounded wait would have produced. What the budget changes is when the
    /// caller is told, not what is written - the same property that makes the
    /// sibling fail-fast path safe.
    /// </para>
    /// </summary>
    SetManyFanOut = 5,

    /// <summary>
    /// The transaction-registry capacity refusal from
    /// <c>TxRegistryGrain.EnsureSagaAdmissionAsync</c>, raised when the
    /// estimated persisted row size of the registry the new saga's transaction
    /// id routes to - the tree's single registry, or one of its
    /// <see cref="LatticeOptions.TxRegistryShardCount"/> shards - is at or above
    /// <see cref="LatticeOptions.TxRegistryAdmissionBudgetBytes"/> and reclaiming
    /// expired tombstones did not bring it back under the budget.
    /// <para>
    /// This seam exists because each registry persists its whole state as one
    /// grain-state row, and the row carries one tombstone per saga completed
    /// within <see cref="LatticeOptions.TxDecisionRetention"/>. Admitting sagas
    /// past the budget would grow the row towards the storage provider's
    /// per-row limit (about 1 MB on Azure Table storage), past which every
    /// registry write fails and every saga routed to it stalls. Since issue
    /// #3501 the registry can be split across shards, each with its own row and
    /// budget, which multiplies the tree's ceiling.
    /// </para>
    /// <para>
    /// <b>Refused before any work.</b> The refusal is raised before the saga
    /// persists its execute phase or touches any shard, so the refused caller
    /// has written nothing and a retry with the same operation id starts
    /// cleanly. Sagas already admitted are never refused.
    /// </para>
    /// <para>
    /// <b>Not retried inside the library.</b> A retry is safe. With one
    /// registry shard it is not useful immediately: capacity returns only as
    /// tombstones age out of the retention window, which takes seconds, not
    /// milliseconds. With more than one shard the refused saga discards its
    /// minted transaction id, so a retry draws a fresh, uniformly chosen shard
    /// that may admit it. Either way, back off, then retry.
    /// </para>
    /// </summary>
    TxRegistryCapacity = 6,

    /// <summary>
    /// The whole-envelope refusal from <c>LatticeGrain.SetManyAsyncCore</c>,
    /// raised when a batch write has consumed
    /// <see cref="LatticeOptions.SetManyEnvelopeBudget"/> across <em>all</em> of
    /// its stages - <c>gate</c>, <c>route</c>, <c>bucket</c> and <c>fanout</c>
    /// together - rather than in the fan-out alone.
    /// <para>
    /// <b>It is a distinct source from <see cref="SetManyFanOut"/> because it
    /// answers a different question.</b> A fan-out refusal says the fan-out was
    /// slow. This one says the fan-out may have been entirely healthy and the
    /// call still ran out of time, because the stages <em>summed</em> past the
    /// deadline. Issue #2685 measured that case directly: a <c>gate</c> of
    /// 4,108.96 ms - 12,085x its 0.34 ms healthy baseline - plus a
    /// <c>fanout</c> of 26,709.17 ms, totalling 30,818 ms against a 30,000 ms
    /// response timeout, with neither stage breaching alone. Attributing both to
    /// one source would erase exactly the distinction an operator needs, and
    /// would send a fan-out investigation after a gate regression.
    /// </para>
    /// <para>
    /// <b>Not automatically retryable</b>, on the same terms as
    /// <see cref="SetManyFanOut"/>: the budget has been spent against a tree
    /// that is not settling, so an immediate retry re-fans the batch into the
    /// same regime. Back off, then retry.
    /// </para>
    /// <para>
    /// <b>The refusal rolls nothing back.</b> <c>SetManyAsync</c> is not atomic
    /// across shards, so branches that already committed stay committed and
    /// branches still in flight are left to run rather than cancelled. The
    /// durable outcome is the one an unbounded wait would have produced; what
    /// changes is when the caller is told and what it is told - the refusal
    /// carries the per-stage breakdown, so the next occurrence is
    /// self-diagnosing instead of an anonymous timeout.
    /// </para>
    /// </summary>
    SetManyEnvelope = 7,

    /// <summary>
    /// A transient storage fault failed a WAL append (issue #6863): the WAL
    /// storage provider classified the fault it raised as transient through
    /// <see cref="IWalStorageProvider.IsTransientAppendFault"/>. Examples on the
    /// Azure Table provider are a <c>500 OperationTimedOut</c> or <c>503
    /// ServerBusy</c> on the entry-group transaction, and the issue #5810
    /// refusal of a phase-2 commit whose batches overlap a commit made since.
    /// The provider's own exception is the
    /// <see cref="Exception.InnerException"/>; non-transient provider faults are
    /// not translated and keep surfacing as they are. A flush that outlives
    /// <see cref="LatticeOptions.WalFlushTimeout"/> while the provider call is
    /// still in flight is reported the same way, with the deadline's
    /// <see cref="TimeoutException"/> as the inner exception. So are a flush the
    /// deactivation drain cancels or force-faults while its provider call is in
    /// flight, and a WAL shard call that outlives the writer's
    /// <see cref="LatticeOptions.WalAppendDispatchTimeout"/> (issue #6865).
    /// <para>
    /// <b>The outcome is unknown.</b> Unlike the admission seams, this one does
    /// not refuse before any work: the write reached the storage provider, and a
    /// storage request that timed out can still commit after the fault surfaced.
    /// The write may have been applied in whole, in part, or not at all, and if
    /// it landed it becomes visible once the WAL shard's resync settles. It is
    /// never reported as known not applied, even for appends refused while that
    /// resync runs, because a batch call can span flushes that did land.
    /// </para>
    /// <para>
    /// <b>Not automatically retryable inside the library</b>, on the same terms
    /// as <see cref="WalAdmission"/>: an immediate retry re-offers the write to
    /// a storage account that has just stalled. Back off, then retry.
    /// Re-issuing the same write is safe when the write is idempotent - a set of
    /// a key to a value, a batch of sets, or an atomic write re-issued under the
    /// same operation id. A write that is not idempotent, such as a read-modify-
    /// write increment, should re-read the key before it retries, because the
    /// first attempt may have landed.
    /// </para>
    /// </summary>
    WalStorageFault = 8,

    /// <summary>
    /// The WAL shard refused appends it had not handed to the storage provider
    /// (issue #6865): the flush that would have carried them never started its
    /// provider call, because the activation's scheduler did not resume the flush
    /// within <see cref="LatticeOptions.WalFlushPreflightTimeout"/>, or because the
    /// shard was draining for deactivation or a WAL move and
    /// <see cref="LatticeOptions.WalDrainBudget"/> ran out before they were
    /// dispatched. The shard's own <see cref="TimeoutException"/> is the
    /// <see cref="Exception.InnerException"/>.
    /// <para>
    /// <b>The outcome is known: nothing was written.</b> A retry re-sends the
    /// write to a shard that is recovering or, after a deactivation, to a fresh
    /// activation, so back off briefly, then retry. A shard draining because the
    /// host is shutting down raises <see cref="LatticeShuttingDownException"/> for
    /// these appends instead. Appends whose provider call was already in flight
    /// when the drain or a deadline gave up on them may have landed, and are
    /// reported as <see cref="WalStorageFault"/>.
    /// </para>
    /// </summary>
    WalShardRefusal = 9,

    /// <summary>
    /// The shard already has <see cref="LatticeOptions.MaxConcurrentBatchWritesPerShard"/>
    /// batch writes open (issue #7068).
    /// <para>
    /// <b>The outcome is known: the shard wrote nothing of the refused batch</b>, and holds
    /// nothing of it. Other shards can have written their part of the batch: the call waits
    /// for them, within <see cref="LatticeOptions.SetManyFanOutBudget"/>, before it reports
    /// the refusal. Send the keys in
    /// <see cref="LatticeSaturatedException.UnappliedKeys"/> again after a short pause, or
    /// the whole batch when that is <see langword="null"/>.
    /// </para>
    /// <para>
    /// The library does not repeat a plain batch by itself, because each waiting batch
    /// would stay in memory, which the limit is there to prevent. An atomic batch is never
    /// refused for this reason.
    /// </para>
    /// </summary>
    ShardBatchWrites = 10,
}
