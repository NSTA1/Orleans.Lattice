using Orleans.Serialization.Cloning;

namespace Orleans.Lattice;

/// <summary>
/// Thrown when an operation is refused because the tree's storage layer is
/// back-pressured - most commonly by the WAL writer admission gate or the
/// atomic-write saga coordinator, when the per-tree saturation signal reported
/// <see cref="WalSaturationState.Saturated"/> for longer than the
/// caller's configured wait budget. <see cref="SaturationSource"/> names the
/// refusing seam; the full list is under <b>Sources</b> below. Distinct from
/// <see cref="LatticeShuttingDownException"/>: saturation is a
/// recoverable steady-state regime (offered load is exceeding the
/// storage layer's sustained drain rate), not a one-way silo
/// shutdown.
/// <para>
/// <b>Caller contract.</b> A caller observing this exception should
/// retry the operation after backing off (typical recovery is
/// 1-10 seconds, until the underlying storage account or per-partition
/// WAL admission gate drains). Long-lived consumers should also
/// reduce offered load on the affected tree until the per-tree
/// <see cref="IWalSaturationSignal"/> reports
/// <see cref="WalSaturationState.Healthy"/> again. Unlike
/// <see cref="LatticeShuttingDownException"/>, retries against the
/// same silo activation can succeed once the regime clears.
/// </para>
/// <para>
/// <b>Sources.</b> Surfaces from several distinct saturation failure
/// shapes that share the same operational meaning ("this tree's
/// storage layer is back-pressured; the operation was refused"):
/// </para>
/// <list type="bullet">
///   <item><description>The writer-side admission refusal from
///   <c>WalCommitLogWriter.PartitionTracker.AcquireAsync</c>, raised
///   when the per-tree <see cref="LatticeOptions.WalAdmissionSaturationWaitBudget"/>
///   elapses with the per-tree saturation signal still reporting
///   <see cref="WalSaturationState.Saturated"/>.</description></item>
///   <item><description>The atomic-write coordinator's caller-facing
///   refusal, raised when the coordinator's quiesce budget (bounded by
///   <see cref="LatticeOptions.WalAppendDispatchTimeout"/>) elapses and
///   the saga refuses to dispatch into a still-saturated tree rather than
///   re-issuing the same row keys into a back-pressured storage account.
///   When this wraps a lower-level refusal, the caller sees the atomic-write
///   refusal with the wrapped refusal as <see cref="Exception.InnerException"/>.
///   A refusal while a cross-tree participant stages its writes is instead
///   converted to a failed prepare vote, so the coordinator aborts the whole
///   batch and the caller sees <see cref="InvalidOperationException"/>.</description></item>
///   <item><description>The snapshot-cursor read-admission refusal
///   from <c>LatticeGrain.OpenSnapshotCursorAsync</c>, raised when
///   <see cref="LatticeOptions.ShedSnapshotOpensWhenSaturated"/> is
///   enabled and the per-tree saturation signal reports
///   <see cref="WalSaturationState.Saturated"/> at the open, so the
///   heavy per-shard baseline capture is shed before it fans out onto
///   shard roots already collapsing under write back-pressure (the
///   Explorer-driven scan storm documented in issue #1053).</description></item>
///   <item><description>The WAL replay permit admission refusal from
///   <c>BPlusLeafGrain.AcquireReplayPermitAsync</c>, raised when the
///   admitted-waiter count already meets the bound derived from
///   <see cref="LatticeOptions.WalReplayPermitQueueDepthPerPermit"/> and
///   the resolved per-silo permit ceiling (issue #3284) <b>and</b> the
///   queue is failing to drain within
///   <see cref="LatticeOptions.WalReplayPermitMaxQueueWait"/> (issue
///   #3290). Unlike the three
///   above it is raised <b>before</b> the caller waits for anything, which
///   is the point: an activation admitted to a queue it cannot reach the
///   head of burns its whole request deadline and then enqueues a
///   replacement, so refusing immediately is the cheaper failure as well
///   as the more honest one. Background starvation drives are refused under
///   this source too, when no shared permit is immediately available or the
///   process-wide GC share is occupied; they never join the replay queue
///   (issue #3480). A drive a leaf's own coverage-lag timer requested is also
///   refused rather than take the last free slot of that share, which is kept
///   for WAL GC sweep drives, or, where the share is a single slot, while a
///   refused sweep drive is waiting for it (issue #3575). A drive's refusal is
///   <b>not</b> raised as this exception: it is returned as the
///   <c>AdmissionRefused</c> starvation-drive verdict and counted, because it
///   is the routine answer to a bounded background drive (issue #3761).</description></item>
///   <item><description>The transaction-registry capacity refusal from
///   <c>TxRegistryGrain.EnsureSagaAdmissionAsync</c>, raised when a new
///   atomic-write saga would grow the persisted row of the registry its
///   transaction id routes to (the tree's single registry, or one of its
///   <see cref="LatticeOptions.TxRegistryShardCount"/> shards) past
///   <see cref="LatticeOptions.TxRegistryAdmissionBudgetBytes"/>.
///   Like the replay-permit refusal it is raised before the saga does any
///   work, and it never refuses a saga that was already admitted.
///   Reported as <see cref="LatticeSaturationSource.TxRegistryCapacity"/>.</description></item>
///   <item><description>The <c>SetManyAsync</c> shard fan-out refusal, raised
///   when the per-shard fan-out has not settled within
///   <see cref="LatticeOptions.SetManyFanOutBudget"/>. Nothing declined these
///   callers; the budget bounds how long they wait, branches already committed
///   stay committed, and an immediate retry re-fans the batch into the same
///   regime, so back off first. Reported as
///   <see cref="LatticeSaturationSource.SetManyFanOut"/>.</description></item>
///   <item><description>The <c>SetManyAsync</c> whole-call envelope refusal,
///   raised when the call exceeds <see cref="LatticeOptions.SetManyEnvelopeBudget"/>
///   across its gate, route, bucket and fan-out stages. It rolls nothing back:
///   branches already committed stay committed and branches still in flight are
///   left to finish, so the budget changes when the caller learns and what it is
///   told, not what is written. Reported as
///   <see cref="LatticeSaturationSource.SetManyEnvelope"/>.</description></item>
///   <item><description>A transient storage fault on a WAL append (issue
///   #6863): the WAL storage provider classified the fault it raised as
///   transient (<see cref="IWalStorageProvider.IsTransientAppendFault"/>), for
///   example a <c>500 OperationTimedOut</c> from Azure Table storage or the
///   issue #5810 phase-2 commit refusal, and the WAL shard surfaces it to every
///   write it fails as this exception with the provider's exception as
///   <see cref="Exception.InnerException"/>. A flush that outlives
///   <see cref="LatticeOptions.WalFlushTimeout"/> with the provider call still in
///   flight surfaces the same way, the deadline's <see cref="TimeoutException"/>
///   inner. It reaches the caller of every
///   data-plane write verb - point and batch writes, atomic writes (wrapped by
///   the saga's own refusal), and writes to a tree with materialised views -
///   whichever WAL backend is in use. <b>Unlike every other source, the
///   outcome is unknown</b>: the provider was asked to write, and a timed-out
///   request can still commit, so the write may have been applied in whole, in
///   part or not at all. Back off, then retry an idempotent write; re-read
///   before retrying one that is not idempotent. A non-transient provider fault
///   is not translated. Reported as
///   <see cref="LatticeSaturationSource.WalStorageFault"/>.</description></item>
///   <item><description>A WAL deadline that refused appends before they were
///   handed to storage (issue #6865): the flush preflight deadline
///   (<see cref="LatticeOptions.WalFlushPreflightTimeout"/>) or a drain whose
///   <see cref="LatticeOptions.WalDrainBudget"/> ran out before the pending
///   batch was dispatched. Nothing was written; the shard's own
///   <see cref="TimeoutException"/> is the inner exception. Reported as
///   <see cref="LatticeSaturationSource.WalShardRefusal"/>; a drain for host
///   shutdown raises <see cref="LatticeShuttingDownException"/> instead. The
///   WAL writer's own deadlines surface the same way: its admission deadline
///   (<see cref="LatticeOptions.WalAppendDispatchTimeout"/> spent waiting for a
///   free partition slot, nothing dispatched) as
///   <see cref="LatticeSaturationSource.WalAdmission"/>, and its dispatch
///   deadline (the WAL shard call outlived the same deadline, outcome unknown)
///   as <see cref="LatticeSaturationSource.WalStorageFault"/>, each with the
///   deadline's <see cref="TimeoutException"/> inside.</description></item>
///   <item><description>The limit of open batch writes per shard
///   (<see cref="LatticeOptions.MaxConcurrentBatchWritesPerShard"/>, issue #7068).
///   The shard refuses the batch before it logs or keeps anything of it. Reported as
///   <see cref="LatticeSaturationSource.ShardBatchWrites"/>.</description></item>
/// </list>
/// <para>
/// The typed slot lets callers that care about the saturation
/// regime explicitly distinguish it from generic
/// <see cref="System.InvalidOperationException"/> failures (which
/// are not back-pressure and should be handled per the caller's
/// normal policy).
/// </para>
/// <para>
/// It derives from <see cref="System.InvalidOperationException"/> for
/// backwards compatibility, but that inheritance is a hazard rather
/// than a convenience, and this type is the worked example of why. A
/// broad <c>catch (InvalidOperationException)</c> written for some
/// unrelated condition absorbs this back-pressure signal and applies
/// its own remediation, which for back-pressure is actively harmful:
/// the routing layer once treated it as a stale routing alias, discarded
/// the whole routing cache and re-fanned-out every shard, amplifying
/// load on a tree that was already saturated in proportion to the shard
/// count. This type therefore implements
/// <see cref="ILatticeDomainFault"/>, so a broad handler declines it
/// with
/// <c>catch (InvalidOperationException ex) when (ex is not ILatticeDomainFault)</c>.
/// Catching this type by name, and backing off, remains the correct
/// handling and is unaffected.
/// </para>
/// <para>
/// Carries the originating <see cref="TreeId"/> so caller-side
/// diagnostics can attribute the back-pressure to the specific tree
/// without parsing the exception message.
/// </para>
/// <para>
/// Every raise is counted on <c>orleans.lattice.saturation.refusals</c>,
/// tagged <c>tree</c> and <c>source</c>, at the seam that raises it, so a
/// refusal rate can be attributed to a seam without reading logs (issue
/// #3761). A saga refusal that wraps an inner refusal counts both, each
/// under its own source.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.LatticeSaturated)]
public sealed class LatticeSaturatedException : InvalidOperationException, ILatticeDomainFault
{
    /// <summary>
    /// Logical tree id whose saturation regime caused the refusal.
    /// Empty on the parameterless constructor; populated on the
    /// production overloads so caller-side diagnostics can attribute
    /// the back-pressure without parsing the exception message.
    /// </summary>
    [Id(0)]
    public string TreeId { get; }

    /// <summary>
    /// Which admission seam refused the operation.
    /// <see cref="LatticeSaturationSource.Unspecified"/> on the constructors
    /// that take no source, and on an exception deserialised from a host that
    /// predates source attribution.
    /// <para>
    /// A caller choosing a <b>retry policy</b> must branch on this rather than
    /// on the exception type: only
    /// <see cref="LatticeSaturationSource.ReplayPermitAdmission"/> refuses
    /// before the caller has done any work, and so is the only source an
    /// automatic retry does not amplify. See
    /// <see cref="LatticeSaturationSource"/> for the per-seam reasoning.
    /// </para>
    /// </summary>
    [Id(1)]
    public LatticeSaturationSource SaturationSource { get; }

    /// <summary>
    /// For a refused <c>SetManyAsync</c> batch, a superset of the batch's keys
    /// that may not have been applied, each listed once; <see langword="null"/>
    /// when that is not known (issue #5970).
    /// <para>
    /// The batch is not atomic, so a refusal can leave part of it applied. A key
    /// is left out of this list only when the shard, or the leaf, that owns it
    /// returned success for it, and its post-commit obligations (the adaptive
    /// split forward, the online-resize mirror, and its <c>Set</c> event) ran
    /// before the refusal was raised. Every key on a refused branch, or on a
    /// branch still in flight when the refusal was raised, is listed. So a
    /// caller may retry only these keys, and every key the batch held still
    /// lands; retrying the whole batch also remains correct, as it always was. A
    /// branch still in flight is not cancelled and can land after the retry, as
    /// before, so re-read a key if the order of its writes matters.
    /// </para>
    /// <para>
    /// <see langword="null"/> whenever the outcome cannot be attributed key by
    /// key: a fault other than saturation on any branch, a cancelled branch, a
    /// branch with an adaptive split, moved slots or an online resize to
    /// forward to, an atomic-write saga's prepared dispatch, a host that
    /// predates this property, or a list past <see cref="MaxUnappliedKeys"/>
    /// keys or <see cref="MaxUnappliedKeyChars"/> characters. A truncated list
    /// is never reported, because it would not be a superset. The keys are not
    /// part of <see cref="Exception.Message"/>, since keys can be user data;
    /// the message gives only their count.
    /// </para>
    /// </summary>
    [Id(2)]
    public IReadOnlyList<string>? UnappliedKeys { get; }

    /// <summary>
    /// Whether the leaf refused a write of one key at its door, before it logged or changed anything, and no part of the
    /// write had been done elsewhere before. Only then may the library send the write again on its own (issue #7015).
    /// <see langword="false"/> means "not known", which is also what a host that predates this says.
    /// </summary>
    [Id(3)]
    internal bool NothingApplied { get; set; }

    /// <summary>
    /// The refusal for the caller of a write whose first part is done: the shard has applied it, and a later step, such as
    /// sending it on to the shard that takes the key over, was refused. That step's own text says that nothing was applied.
    /// </summary>
    internal LatticeSaturatedException AfterPartOfTheWrite() => WriteOutcomeUnknown
        ? this
        : new(
            "The write may have been applied: an earlier step or try got through, and a later one was refused, see the inner exception. "
            + "Repeat it only if that is harmless; otherwise read the key first.",
            TreeId,
            LatticeSaturationSource.WalStorageFault,
            this);

    /// <summary>
    /// <see langword="true"/> when this refusal, or one in its
    /// <see cref="Exception.InnerException"/> chain, carries
    /// <see cref="LatticeSaturationSource.WalStorageFault"/>: a transient storage fault
    /// failed a WAL append (issue #6863), so the refused write's outcome is unknown and it
    /// may have been applied in whole or in part. <see langword="false"/> for every other
    /// source, which refuses before the write reaches the store or, for a batch, reports
    /// what may not have landed in <see cref="UnappliedKeys"/>. An atomic-write saga's
    /// <see cref="LatticeSaturationSource.AtomicWriteSaga"/> refusal reports
    /// <see langword="true"/> when it wraps a storage fault. Derived from the chain, so it
    /// survives serialization without a field of its own.
    /// </summary>
    public bool WriteOutcomeUnknown
    {
        get
        {
            for (Exception? e = this; e is not null; e = e.InnerException)
            {
                if (e is LatticeSaturatedException { SaturationSource: LatticeSaturationSource.WalStorageFault })
                {
                    return true;
                }
            }

            return false;
        }
    }

    /// <summary>
    /// The most keys <see cref="UnappliedKeys"/> lists. A refusal with more
    /// unapplied keys reports <see langword="null"/> and gives the count in its
    /// message.
    /// </summary>
    public const int MaxUnappliedKeys = 16_384;

    /// <summary>
    /// The most characters, summed over its keys, that
    /// <see cref="UnappliedKeys"/> carries, which bounds the list's size on the
    /// wire. Past it the list is <see langword="null"/>.
    /// </summary>
    public const int MaxUnappliedKeyChars = 1_048_576;

    /// <summary>
    /// Initialises a refusal of a batch write that reports the keys it may not
    /// have applied (issue #5970). <paramref name="unappliedKeys"/> is copied,
    /// with duplicates removed; past <see cref="MaxUnappliedKeys"/> keys or
    /// <see cref="MaxUnappliedKeyChars"/> characters it is dropped and
    /// <see cref="UnappliedKeys"/> is <see langword="null"/>. The message is
    /// <paramref name="message"/> followed by the count, never the keys.
    /// </summary>
    /// <param name="message">Diagnostic context describing which operation was refused and why.</param>
    /// <param name="treeId">Logical tree id whose saturation regime caused the refusal.</param>
    /// <param name="source">The admission seam that refused the operation.</param>
    /// <param name="unappliedKeys">A superset of the keys that may not have been applied.</param>
    /// <param name="batchCount">The number of entries in the refused batch.</param>
    /// <param name="innerException">The underlying cause, or <see langword="null"/>.</param>
    internal LatticeSaturatedException(
        string message,
        string treeId,
        LatticeSaturationSource source,
        IEnumerable<string> unappliedKeys,
        int batchCount,
        Exception? innerException)
        : this(message, treeId, source, Bound(unappliedKeys), batchCount, innerException)
    {
    }

    private LatticeSaturatedException(
        string message,
        string treeId,
        LatticeSaturationSource source,
        (IReadOnlyList<string>? Keys, int Count) bounded,
        int batchCount,
        Exception? innerException)
        : base(DescribeUnapplied(message, bounded, batchCount), innerException)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        TreeId = treeId;
        SaturationSource = source;
        UnappliedKeys = bounded.Keys;
    }

    private static (IReadOnlyList<string>? Keys, int Count) Bound(IEnumerable<string> unappliedKeys)
    {
        ArgumentNullException.ThrowIfNull(unappliedKeys);
        var distinct = new HashSet<string>(StringComparer.Ordinal);
        var ordered = new List<string>();
        long chars = 0;
        var overflow = false;
        foreach (var key in unappliedKeys)
        {
            if (!distinct.Add(key))
                continue;

            chars += key.Length;
            if (ordered.Count >= MaxUnappliedKeys || chars > MaxUnappliedKeyChars)
                overflow = true;

            if (!overflow)
                ordered.Add(key);
        }

        return overflow ? (null, distinct.Count) : (ordered.AsReadOnly(), ordered.Count);
    }

    private static string DescribeUnapplied(string message, (IReadOnlyList<string>? Keys, int Count) bounded, int batchCount)
        => bounded.Keys is null
            ? $"{message} {bounded.Count} of {batchCount} key(s) may not have been applied; too many to list, so UnappliedKeys is null and the whole batch should be retried."
            : $"{message} {bounded.Count} of {batchCount} key(s) may not have been applied; retry those listed in UnappliedKeys.";

    /// <summary>
    /// Initialises a new instance with no diagnostic message and an
    /// empty <see cref="TreeId"/>. Provided to satisfy the framework's
    /// exception construction contract; production throw sites use
    /// the overloads that carry diagnostic context.
    /// </summary>
    public LatticeSaturatedException()
    {
        TreeId = string.Empty;
    }

    /// <summary>
    /// Initialises a new instance with the specified diagnostic
    /// message and an empty <see cref="TreeId"/>.
    /// </summary>
    /// <param name="message">Diagnostic context describing which operation was refused and why.</param>
    public LatticeSaturatedException(string message) : base(message)
    {
        TreeId = string.Empty;
    }

    /// <summary>
    /// Initialises a new instance with the specified diagnostic
    /// message and wrapped inner exception, and an empty
    /// <see cref="TreeId"/>.
    /// </summary>
    /// <param name="message">Diagnostic context describing which operation was refused and why.</param>
    /// <param name="innerException">The underlying cause (admission deadline, saga quiesce timeout, or another saturated-regime indicator).</param>
    public LatticeSaturatedException(string message, Exception innerException)
        : base(message, innerException)
    {
        TreeId = string.Empty;
    }

    /// <summary>
    /// Initialises a new instance with the specified diagnostic
    /// message and originating tree id. The primary production throw
    /// shape; preferred over the message-only overload so caller-side
    /// diagnostics can attribute the back-pressure to a specific
    /// tree without parsing the exception message.
    /// </summary>
    /// <param name="message">Diagnostic context describing which operation was refused and why.</param>
    /// <param name="treeId">Logical tree id whose saturation regime caused the refusal.</param>
    public LatticeSaturatedException(string message, string treeId) : base(message)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        TreeId = treeId;
    }

    /// <summary>
    /// Initialises a new instance with the specified diagnostic
    /// message, originating tree id, and wrapped inner exception.
    /// Production throw sites that observed the saturation regime
    /// through an underlying exception (e.g. the writer's drain
    /// release converting to a saturation refusal) use this
    /// overload to preserve the inner cause for log diagnostics.
    /// </summary>
    /// <param name="message">Diagnostic context describing which operation was refused and why.</param>
    /// <param name="treeId">Logical tree id whose saturation regime caused the refusal.</param>
    /// <param name="innerException">The underlying cause.</param>
    public LatticeSaturatedException(string message, string treeId, Exception innerException)
        : base(message, innerException)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        TreeId = treeId;
    }

    /// <summary>
    /// Initialises a new instance with the specified diagnostic message,
    /// originating tree id, and the admission seam that refused the operation.
    /// Preferred over <see cref="LatticeSaturatedException(string, string)"/>
    /// at any throw site, because <see cref="SaturationSource"/> is what lets a caller
    /// retry the one refusal that is safe to retry without also retrying the
    /// three that amplify.
    /// </summary>
    /// <param name="message">Diagnostic context describing which operation was refused and why.</param>
    /// <param name="treeId">Logical tree id whose saturation regime caused the refusal.</param>
    /// <param name="source">The admission seam that refused the operation.</param>
    public LatticeSaturatedException(string message, string treeId, LatticeSaturationSource source)
        : base(message)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        TreeId = treeId;
        SaturationSource = source;
    }

    /// <summary>
    /// Initialises a new instance with the specified diagnostic message,
    /// originating tree id, admission seam, and wrapped inner exception.
    /// </summary>
    /// <param name="message">Diagnostic context describing which operation was refused and why.</param>
    /// <param name="treeId">Logical tree id whose saturation regime caused the refusal.</param>
    /// <param name="source">The admission seam that refused the operation.</param>
    /// <param name="innerException">The underlying cause.</param>
    public LatticeSaturatedException(
        string message, string treeId, LatticeSaturationSource source, Exception innerException)
        : base(message, innerException)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        TreeId = treeId;
        SaturationSource = source;
    }
}

/// <summary>
/// Same-silo deep-copier for <see cref="LatticeSaturatedException"/>. Orleans deep-copies a grain result
/// across an in-process (co-located) boundary instead of serialising it, and the
/// generated copier for a <c>[GenerateSerializer]</c> exception deriving from a BCL
/// exception subclass requests a copier for that base type, which Orleans does not
/// provide - so a same-silo throw would fail with an opaque <c>KeyNotFoundException</c>
/// ("Could not find a base type copier for ...") and mask the real, actionable fault.
/// An exception is immutable once constructed, so returning the same instance is a
/// correct deep copy and keeps the typed exception intact (the cross-silo serialise
/// path is unaffected).
/// </summary>
[RegisterCopier]
internal sealed class LatticeSaturatedExceptionCopier : IDeepCopier<LatticeSaturatedException>
{
    /// <inheritdoc />
    public LatticeSaturatedException? DeepCopy(LatticeSaturatedException? input, CopyContext context) => input;
}
