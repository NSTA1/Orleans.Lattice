using System.Threading.Channels;
using Azure;
using Azure.Data.Tables;

namespace Orleans.Lattice.Storage.AzureTable;

/// <summary>
/// Per-shard phase-two commit worker for the two-phase append protocol
/// (the strict offset-ordered phase-2 stage of the two-phase WAL
/// commit). Phase 1 of an append commits the batch's entry rows
/// atomically inside a distinct batch partition (there is no per-batch
/// HEAD row) - that step gets true cross-batch parallelism because
/// each batch hits its own Azure Tables partition server. Phase 2
/// commits one manifest row (<c>M{startOffset:D19}</c>) plus the
/// shard's tail-pointer upsert (<c>TAIL</c>) atomically inside the
/// shard's manifest partition; the manifest tail must be monotonic so
/// the worker drains pending phase-2 commits in strict
/// <c>startOffset</c> order regardless of phase-1 completion order.
/// <para>
/// The worker is lazily created per <c>(treeId, shardIndex)</c> the
/// first time a phase-2 commit is enqueued and lives for the lifetime
/// of the owning <see cref="AzureTableWalStorageProvider"/>. One Task
/// + one bounded <see cref="Channel{T}"/> per active shard; shards
/// are bounded by Orleans activation counts, so the overhead
/// amortises across the lifetime of the silo.
/// </para>
/// <para>
/// <b>Ordering primitive.</b> The worker uses a <see cref="SortedSet{T}"/>
/// keyed by <c>startOffset</c> as a min-heap: arriving phase-2 work
/// is enqueued under the channel's monitor, the worker drains the
/// channel into the sorted set, then commits in ascending offset
/// order. A pending commit with offset <c>K</c> only fires when every
/// pending offset less than <c>K</c> has already fired; this is the
/// "manifest-consistent-through" watermark the reconciliation step
/// (stage 2c) relies on.
/// </para>
/// <para>
/// <b>Failure model.</b> Mirrors <c>WalShardGrain</c>'s sticky-failure
/// behaviour. A failed manifest transaction faults the in-flight work
/// item plus every later pending work item, because their tail offsets
/// are now stale and committing them would advance TAIL past a hole
/// the reconciliation step needs to see. The worker then continues
/// to drain new arrivals (which will start at the post-failure
/// resync's recovered offset and are independent of the faulted
/// window).
/// </para>
/// </summary>
internal sealed class PhaseTwoWorker : IAsyncDisposable
{
    /// <summary>
    /// Submits a manifest transaction and returns the ETag its last action - the
    /// <c>TAIL</c> write, when there is one - left on the row.
    /// </summary>
    private readonly Func<IReadOnlyList<TableTransactionAction>, CancellationToken, Task<ETag?>> _submit;

    /// <summary>
    /// The shard's commit fence on this provider instance (issue #5810), or
    /// <see langword="null"/> for a test worker with no table behind it, which keeps
    /// the historical unconditional <c>TAIL</c> upsert.
    /// </summary>
    private readonly WalShardCommitFence? _fence;

    /// <summary>
    /// Where the batches of a failed commit are recorded for reconciliation to
    /// settle, or <see langword="null"/> for a test worker that does not track them.
    /// </summary>
    private readonly WalShardFailedBatches? _failedBatches;

    /// <summary>
    /// The shard's cached retained payload total (issue #6762), carried forward by
    /// each commit that lands and dropped by one that fails or is abandoned, or
    /// <see langword="null"/> for a test worker that does not track it.
    /// </summary>
    private readonly WalShardRetainedBytes? _retained;

    /// <summary>
    /// Proves a manifest transaction that failed with 409 / 404 already committed
    /// (see <see cref="AzureTableWalStorageProvider.IsIdempotentPhaseTwoReplayAsync"/>),
    /// or <see langword="null"/> when a failed submit is never re-examined.
    /// </summary>
    private readonly Func<IReadOnlyList<TableTransactionAction>, CancellationToken, Task<PhaseTwoReplayProof>>? _verifyReplay;
    private readonly string _manifestPartitionKey;
    private readonly Channel<PhaseTwoCommit> _arrivals;
    private readonly Task _drainLoop;
    private readonly CancellationTokenSource _shutdown;
    private readonly SortedSet<PhaseTwoCommit> _pending;
    private long _highestCommittedEndOffset = -1L;

    /// <summary>
    /// Guards the accepted-range state
    /// (<see cref="_acceptedRanges"/>). Taken on the enqueue path -
    /// which has many concurrent writers, matching the channel's
    /// <c>SingleWriter = false</c> - and on the drain loop's commit
    /// and fault-reset paths, so the set can never be read
    /// half-updated. The critical section is a handful of dictionary
    /// operations with no I/O and no continuation, so it never
    /// contends with the Azure round-trip.
    /// </summary>
    private readonly object _acceptedGate = new();

    /// <summary>
    /// Batches this worker has accepted for phase 2 and not yet
    /// pruned, keyed by start offset with the batch's
    /// <c>endOffsetInclusive</c> as the value.
    /// <para>
    /// An entry here is <b>durable</b>: phase 1 committed its entry
    /// rows atomically, in the batch's own partition, before the
    /// provider dispatched phase 2.
    /// What it is missing is only the manifest row and the <c>TAIL</c>
    /// upsert - precisely the state
    /// <see cref="AzureTableWalStorageProvider.ReconcileAsync"/> rolls
    /// <i>forward</i> while it starts above <c>TAIL</c>.
    /// </para>
    /// <para>
    /// <see cref="ContiguousAcceptedEndOffsetInclusive"/> walks this
    /// set upward from a caller-supplied persisted <c>TAIL</c>, so
    /// nothing is ever reported across a gap and the answer never
    /// exceeds what crash recovery would keep. The set is bounded by the
    /// producer's in-flight batch count
    /// (<c>WalMaxPendingBatches</c>): entries are pruned as phase 2
    /// commits them and cleared wholesale when a commit fails.
    /// </para>
    /// <para>
    /// This is an in-memory notion, strictly separate from the
    /// persisted <c>TAIL</c> row. It is never written to <c>TAIL</c>
    /// early and is never consulted on the reconciliation path, both
    /// of which continue to see only what phase 2 actually committed.
    /// </para>
    /// </summary>
    private readonly SortedDictionary<long, long> _acceptedRanges = new();

    /// <summary>
    /// The completion of each batch in <see cref="_acceptedRanges"/>, keyed by
    /// the same start offset and pruned and discarded with it, so
    /// <see cref="WhenAcceptedCommitsSettledAsync"/> can wait for exactly the
    /// batches that are accepted but not yet in the manifest.
    /// </summary>
    private readonly Dictionary<long, Task> _acceptedCommits = new();

    /// <summary>
    /// Cached <see cref="LatticeMetrics.TagTree"/> tag forwarded to
    /// <see cref="LatticeMetrics.ProviderCommitDuration"/> and
    /// <see cref="LatticeMetrics.ProviderPhase2BatchSize"/>. Populated
    /// from the production constructor; the test constructor passes an
    /// empty string and the tag still publishes (Phase A diagnostics
    /// are observability-only and tolerate an empty tree tag in
    /// fixture-only scenarios).
    /// </summary>
    private readonly KeyValuePair<string, object?> _treeTag;

    /// <summary>
    /// Cached derived owning-tenant tag for the same instruments as
    /// <see cref="_treeTag"/>.
    /// </summary>
    private readonly KeyValuePair<string, object?> _tenantTag;

    /// <summary>
    /// Cached <see cref="LatticeMetrics.TagShard"/> tag for the same
    /// instruments as <see cref="_treeTag"/>.
    /// </summary>
    private readonly KeyValuePair<string, object?> _shardTag;

    /// <summary>
    /// Cached <see cref="LatticeMetrics.TagPipelinePhaseTwo"/> tag
    /// forwarded to the worker's
    /// <see cref="LatticeMetrics.ProviderCommitDuration"/> and
    /// <see cref="LatticeMetrics.ProviderRetryExhausted"/> records.
    /// Same provider-singleton lifetime as the value on the parent
    /// <see cref="AzureTableWalStorageProvider"/>; the worker simply
    /// re-emits it so the phase-2 series carries the same option-state
    /// dimension as phase-1, and the Phase A attribution sweep can
    /// pivot both phases in a single dashboard query.
    /// </summary>
    private readonly KeyValuePair<string, object?> _pipelinePhaseTwoTag;

    /// <summary>
    /// Wall-time window the drain loop deliberately waits after the
    /// first arrival but before submitting, so additional commits can
    /// coalesce into the same Azure Tables transaction. Captured from
    /// <see cref="AzureTableWalStorageOptions.PhaseTwoCoalescingWindow"/>
    /// at construction time. <see cref="TimeSpan.Zero"/> preserves the
    /// historical drain-on-first-signal behaviour (no delay). Always
    /// non-negative (validated upstream).
    /// </summary>
    private readonly TimeSpan _coalescingWindow;

    /// <summary>
    /// The appends that may still join a waiting commit (issue #7113), or <see langword="null"/>
    /// to wait the whole <see cref="_coalescingWindow"/> for them. An append that starts to write
    /// its rows later comes too late for this commit, unless storage answers within the window.
    /// </summary>
    private readonly WalShardWriteTracker? _phaseOne;

    /// <summary>
    /// Optional finite per-commit deadline applied around the Azure
    /// Tables <c>SubmitTransactionAsync</c> round-trip inside
    /// <see cref="CommitBatchAsync"/>. Captured from
    /// <see cref="AzureTableWalStorageOptions.PhaseTwoCommitTimeout"/>
    /// at construction time. <see langword="null"/> preserves the
    /// historical behaviour where a single commit is bounded only by
    /// the worker's lifetime token; a positive value converts an
    /// unbounded Azure-call hang into a bounded fault so the per-shard
    /// drain loop cannot wedge indefinitely on one stuck transaction.
    /// The deadline bounds the worker's wait, not the transaction: the
    /// abandoned submit keeps running and is fenced in
    /// <see cref="AbandonedSubmits"/> until it completes (#3458).
    /// </summary>
    private readonly TimeSpan? _commitTimeout;

    /// <summary>
    /// Default for <see cref="_abandonedSubmitSettleCap"/>: 60 seconds.
    /// Comfortably above the transport's own bound on one transaction under
    /// the provider defaults (four attempts of the 10 s
    /// <see cref="AzureTableWalStorageOptions.DefaultRetryNetworkTimeout"/>
    /// plus backoff), so a genuinely in-flight submit settles on its own
    /// long before the cap cancels it.
    /// </summary>
    internal static readonly TimeSpan DefaultAbandonedSubmitSettleCap = TimeSpan.FromSeconds(60);

    /// <summary>
    /// How long a submit abandoned on <see cref="_commitTimeout"/> may keep
    /// running before the worker cancels it, so a transport that never
    /// returns cannot hold <see cref="AbandonedSubmits"/> forever (#3458).
    /// A resync that cannot wait this long does not proceed under the live
    /// submit: its caller's own budget expires first, and the WAL shard
    /// keeps its sticky latch and deactivates (#3348).
    /// </summary>
    private readonly TimeSpan _abandonedSubmitSettleCap;

    /// <summary>
    /// Production constructor. Captures the provider's table-client
    /// lookup and adapts it to the worker's narrower transaction-submit
    /// seam so the worker has no <see cref="TableClient"/> dependency
    /// of its own (which keeps the test surface lean).
    /// </summary>
    public PhaseTwoWorker(
        Func<CancellationToken, ValueTask<TableClient>> tableProvider,
        string manifestPartitionKey,
        string treeId,
        int shardIndex,
        KeyValuePair<string, object?> pipelinePhaseTwoTag,
        TimeSpan coalescingWindow,
        TimeSpan? commitTimeout = null,
        TimeSpan? abandonedSubmitSettleCap = null,
        WalShardCommitFence? fence = null,
        WalShardFailedBatches? failedBatches = null,
        WalShardRetainedBytes? retained = null,
        WalShardWriteTracker? phaseOne = null)
        : this(
            async (actions, cancellationToken) =>
            {
                var table = await tableProvider(cancellationToken).ConfigureAwait(false);
                var response = await table.SubmitTransactionAsync(actions, cancellationToken).ConfigureAwait(false);
                var results = response.Value;
                return results.Count == actions.Count ? results[^1].Headers.ETag : null;
            },
            manifestPartitionKey,
            treeId,
            shardIndex,
            pipelinePhaseTwoTag,
            coalescingWindow,
            commitTimeout,
            abandonedSubmitSettleCap,
            async (actions, cancellationToken) =>
            {
                var table = await tableProvider(cancellationToken).ConfigureAwait(false);
                return await AzureTableWalStorageProvider.ProvePhaseTwoReplayAsync(table, actions, cancellationToken)
                    .ConfigureAwait(false);
            },
            fence,
            failedBatches,
            retained,
            phaseOne)
    {
    }

    /// <summary>
    /// Test-only constructor that lets a unit test substitute the
    /// transaction-submit seam with a recording / failing delegate.
    /// The submit delegate receives the exact
    /// <see cref="TableTransactionAction"/> sequence the worker would
    /// have sent to Azure Tables; its returned <see cref="Task"/>
    /// stand-in determines whether the worker treats the commit as
    /// durable (completed) or faulted (faulted). Coalescing window
    /// defaults to <see cref="TimeSpan.Zero"/>.
    /// </summary>
    internal PhaseTwoWorker(
        Func<IReadOnlyList<TableTransactionAction>, CancellationToken, Task> submit,
        string manifestPartitionKey)
        : this(submit, manifestPartitionKey, TimeSpan.Zero)
    {
    }

    /// <summary>
    /// Test-only constructor that lets a unit test choose an explicit
    /// coalescing window in addition to substituting the submit seam, and
    /// optionally the replay proof a failed submit is re-examined with.
    /// </summary>
    internal PhaseTwoWorker(
        Func<IReadOnlyList<TableTransactionAction>, CancellationToken, Task> submit,
        string manifestPartitionKey,
        TimeSpan coalescingWindow,
        TimeSpan? commitTimeout = null,
        TimeSpan? abandonedSubmitSettleCap = null,
        Func<IReadOnlyList<TableTransactionAction>, CancellationToken, Task<PhaseTwoReplayProof>>? verifyReplay = null)
        : this(
            async (actions, cancellationToken) =>
            {
                await submit(actions, cancellationToken).ConfigureAwait(false);
                return (ETag?)null;
            },
            manifestPartitionKey,
            treeId: string.Empty,
            shardIndex: 0,
            // Test constructor: default the pipeline tag to false so
            // emitted records still carry a stable, observable value.
            // Production callers thread the provider's actual setting.
            pipelinePhaseTwoTag: new KeyValuePair<string, object?>(
                LatticeMetrics.TagPipelinePhaseTwo, false),
            coalescingWindow,
            commitTimeout,
            abandonedSubmitSettleCap,
            verifyReplay,
            fence: null)
    {
    }

    /// <summary>
    /// Test-only constructor for the fenced commit path (issue #5810): the submit seam
    /// returns the ETag the transaction left on <c>TAIL</c>, as the production seam does.
    /// </summary>
    internal PhaseTwoWorker(
        Func<IReadOnlyList<TableTransactionAction>, CancellationToken, Task<ETag?>> submit,
        string manifestPartitionKey,
        WalShardCommitFence fence,
        WalShardFailedBatches? failedBatches = null)
        : this(
            submit,
            manifestPartitionKey,
            treeId: string.Empty,
            shardIndex: 0,
            pipelinePhaseTwoTag: new KeyValuePair<string, object?>(LatticeMetrics.TagPipelinePhaseTwo, false),
            TimeSpan.Zero,
            fence: fence,
            failedBatches: failedBatches)
    {
    }

    private PhaseTwoWorker(
        Func<IReadOnlyList<TableTransactionAction>, CancellationToken, Task<ETag?>> submit,
        string manifestPartitionKey,
        string treeId,
        int shardIndex,
        KeyValuePair<string, object?> pipelinePhaseTwoTag,
        TimeSpan coalescingWindow,
        TimeSpan? commitTimeout = null,
        TimeSpan? abandonedSubmitSettleCap = null,
        Func<IReadOnlyList<TableTransactionAction>, CancellationToken, Task<PhaseTwoReplayProof>>? verifyReplay = null,
        WalShardCommitFence? fence = null,
        WalShardFailedBatches? failedBatches = null,
        WalShardRetainedBytes? retained = null,
        WalShardWriteTracker? phaseOne = null)
    {
        _submit = submit;
        _fence = fence;
        _failedBatches = failedBatches;
        _retained = retained;
        _phaseOne = phaseOne;
        _verifyReplay = verifyReplay;
        _manifestPartitionKey = manifestPartitionKey;
        _treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, treeId);
        _tenantTag = LatticeTenantLabel.ForTree(treeId);
        _shardTag = new KeyValuePair<string, object?>(LatticeMetrics.TagShard, shardIndex);
        _pipelinePhaseTwoTag = pipelinePhaseTwoTag;
        _coalescingWindow = coalescingWindow;
        _commitTimeout = commitTimeout;
        _abandonedSubmitSettleCap = abandonedSubmitSettleCap ?? DefaultAbandonedSubmitSettleCap;
        _arrivals = Channel.CreateUnbounded<PhaseTwoCommit>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false,
        });
        _pending = new SortedSet<PhaseTwoCommit>(PhaseTwoCommitByStartOffset.Instance);
        _shutdown = new CancellationTokenSource();

        // Suppress ExecutionContext flow into the drain loop so the
        // background pump does not inherit AsyncLocal state (e.g.
        // Activity.Current, AmbientTransaction) from the first
        // caller that activated this worker. The drain loop services
        // every subsequent append on the shard, so any flowed value
        // would silently leak across logically independent commits;
        // suppressing the flow is the standard pattern for a
        // long-lived background pump.
        using (ExecutionContext.SuppressFlow())
        {
            _drainLoop = Task.Run(() => DrainLoopAsync(_shutdown.Token));
        }
    }

    /// <summary>
    /// Enqueues a phase-2 commit and returns a task that completes
    /// when the worker has durably written the manifest row + TAIL
    /// pointer. The task faults with the underlying
    /// <see cref="Exception"/> on transaction failure.
    /// <paramref name="generation"/> is the commit fence generation the batch was
    /// claimed under (issue #5810); a batch claimed under an older one is refused.
    /// <paramref name="packed"/> holds the entries of a packed batch, which the commit
    /// stores in the manifest row; <see langword="null"/> for a batch whose rows are stored.
    /// </summary>
    public Task EnqueueAsync(long startOffset, long endOffsetInclusive, bool hasCandidateRow = true, long payloadBytes = 0L, long generation = 0L, byte[]? packed = null)
    {
        var tcs = new PhaseTwoCompletion();
        var commit = new PhaseTwoCommit(startOffset, endOffsetInclusive, hasCandidateRow, payloadBytes, tcs, generation, packed);

        // The publish and the accept happen under one gate. The drain
        // loop can pick the arrival up and fault it the instant it is
        // written, and its DiscardAcceptedRanges takes this same gate
        // - so without the shared critical section a reset could land
        // between the write and the accept, and the accept would then
        // silently resurrect a batch that had just been faulted.
        // TryWrite on an unbounded channel created with
        // AllowSynchronousContinuations = false never runs a
        // continuation inline, so nothing re-enters the gate here.
        lock (_acceptedGate)
        {
            if (!_arrivals.Writer.TryWrite(commit))
            {
                // Unbounded channel - this is only reachable if the
                // channel was already completed by Dispose.
                tcs.TrySetException(new ObjectDisposedException(nameof(PhaseTwoWorker)));
                return tcs.Task;
            }

            // Record the batch as accepted only once it is genuinely
            // queued. A batch that failed to enqueue is faulted above
            // and must never be vouched for. Nor may a packed batch, of
            // which nothing is stored before its commit: it leaves a hole,
            // above which nothing is vouched for either.
            if (packed is null)
            {
                _acceptedRanges[startOffset] = endOffsetInclusive;
            }

            _acceptedCommits[startOffset] = tcs.Task;
            OutstandingCommits.Enter();
        }

        return tcs.Task;
    }

    /// <summary>
    /// Highest end offset this worker can vouch for as durable and
    /// gap-free, given the shard's currently persisted <c>TAIL</c>.
    /// <para>
    /// The answer is anchored on <paramref name="persistedTail"/>
    /// rather than on any self-seeded mark, and that is the whole
    /// subtlety. Phase 1 completes out of order, so the accepted set
    /// can transiently contain a hole - batch <c>[8..11]</c> can be
    /// accepted while <c>[4..7]</c> is still in phase 1, and it can
    /// even be the <i>first</i> batch this lazily-created worker ever
    /// sees. Reporting <c>11</c> there would assert durability across
    /// offsets that are not stored yet. Walking upward from the persisted
    /// <c>TAIL</c> instead reports only the unbroken run, all of which
    /// <see cref="AzureTableWalStorageProvider.ReconcileAsync"/> would
    /// keep.
    /// </para>
    /// <para>
    /// The walk starts at the higher of <paramref name="persistedTail"/>
    /// and the <c>TAIL</c> this worker has itself committed, because the
    /// caller's read of the persisted row can be stale by the time the
    /// walk runs (issue #5466). A commit that lands between that read and
    /// this call prunes its range from the accepted set, so a walk anchored
    /// on the stale value alone finds a hole where the pruned batch was and
    /// stops short of an offset that is durable and committed. The commit
    /// raises the worker's mark before it prunes, and both are observed
    /// under the accepted-set gate, so every pruned range is covered by the
    /// mark this walk reads.
    /// </para>
    /// </summary>
    /// <param name="persistedTail">
    /// The shard's persisted <c>TAIL</c> offset, or <c>-1</c> when the
    /// shard has no <c>TAIL</c> row yet.
    /// </param>
    /// <returns>
    /// The higher of <paramref name="persistedTail"/> and this worker's
    /// committed <c>TAIL</c> when no accepted batch contiguously extends
    /// it; otherwise the inclusive end of the contiguous accepted run
    /// above it.
    /// </returns>
    public long ContiguousAcceptedEndOffsetInclusive(long persistedTail)
    {
        long frontier;
        lock (_acceptedGate)
        {
            // Read inside the gate: PruneAcceptedRanges runs under it and
            // only after RaiseHighestCommittedEndOffset, so a range missing
            // from the set because it was pruned is covered by this value.
            frontier = Math.Max(persistedTail, Interlocked.Read(ref _highestCommittedEndOffset));

            // SortedDictionary enumerates ascending by key, so one
            // forward pass finds the whole contiguous run and stops
            // at the first hole.
            foreach (var (start, endInclusive) in _acceptedRanges)
            {
                if (start <= frontier)
                {
                    // Already covered - but a batch straddling the
                    // frontier still extends it.
                    if (endInclusive > frontier)
                    {
                        frontier = endInclusive;
                    }
                    continue;
                }

                if (start > frontier + 1L)
                {
                    // A hole. Everything above it is unreachable.
                    break;
                }

                frontier = endInclusive;
            }
        }

        return frontier;
    }

    /// <summary>
    /// Number of accepted ranges not yet pruned by a phase-2 commit or
    /// discarded by a fault. Test-only observation of the set's bound,
    /// which <see cref="ContiguousAcceptedEndOffsetInclusive"/> cannot
    /// reveal because a pruned range is covered by the committed mark.
    /// </summary>
    internal int AcceptedRangeCount
    {
        get
        {
            lock (_acceptedGate)
            {
                return _acceptedRanges.Count;
            }
        }
    }

    /// <summary>
    /// Completes when every batch accepted for phase 2 at the moment of the
    /// call has settled: committed to the manifest (so readers see it) or
    /// faulted (the fault is rethrown). Batches accepted after the call are
    /// not waited on, so a busy shard cannot starve the caller.
    /// </summary>
    internal Task WhenAcceptedCommitsSettledAsync()
    {
        lock (_acceptedGate)
        {
            return _acceptedCommits.Count == 0
                ? Task.CompletedTask
                : Task.WhenAll([.. _acceptedCommits.Values]);
        }
    }

    /// <summary>
    /// Drops accepted ranges that phase 2 has now committed, so the
    /// set stays bounded by what is actually in flight.
    /// </summary>
    /// <param name="committedEndOffsetInclusive">
    /// The <c>TAIL</c> offset phase 2 just persisted.
    /// </param>
    private void PruneAcceptedRanges(long committedEndOffsetInclusive)
    {
        lock (_acceptedGate)
        {
            while (_acceptedRanges.Count > 0)
            {
                var (start, endInclusive) = FirstAcceptedRange();
                if (endInclusive > committedEndOffsetInclusive)
                {
                    break;
                }
                _acceptedRanges.Remove(start);
                _acceptedCommits.Remove(start);
            }
        }
    }

    /// <summary>Drops the packed batches of a commit that landed, which <see cref="PruneAcceptedRanges"/> does not see.</summary>
    private void ForgetPacked(List<PhaseTwoCommit> commits)
    {
        lock (_acceptedGate)
        {
            for (var i = 0; i < commits.Count; i++)
            {
                if (commits[i].Packed is not null)
                {
                    _acceptedCommits.Remove(commits[i].StartOffset);
                }
            }
        }
    }

    /// <summary>
    /// Records a batch whose commit failed for the next reconciliation to reclaim its
    /// rows. A packed batch has none.
    /// </summary>
    private void NoteFailed(in PhaseTwoCommit commit)
    {
        if (commit.Packed is null)
        {
            _failedBatches?.Add(commit.StartOffset, commit.EndOffsetInclusive);
        }
    }

    private KeyValuePair<long, long> FirstAcceptedRange()
    {
        foreach (var range in _acceptedRanges)
        {
            return range;
        }
        throw new InvalidOperationException("The accepted-range set is empty.");
    }

    /// <summary>
    /// Discards every accepted range, so the worker vouches for
    /// nothing beyond the persisted <c>TAIL</c>.
    /// <para>
    /// Called when a phase-2 commit fails and at shutdown. The
    /// sticky-failure model faults the in-flight batch and every later
    /// pending one, and the producer resyncs from the persisted
    /// <c>TAIL</c>, so the worker can no longer vouch for anything it
    /// has not already committed. Reporting those offsets afterwards
    /// would be exactly the lie this set exists to avoid. Ranges that
    /// <i>did</i> commit are already reflected in <c>TAIL</c>, so
    /// clearing wholesale loses nothing.
    /// </para>
    /// </summary>
    private void DiscardAcceptedRanges()
    {
        lock (_acceptedGate)
        {
            _acceptedRanges.Clear();
            _acceptedCommits.Clear();
        }
    }

    /// <summary>
    /// Discards the one accepted range starting at <paramref name="startOffset"/>, for a
    /// commit refused on its own while the rest of the worker's commits stay vouched for.
    /// </summary>
    private void DiscardAcceptedRange(long startOffset)
    {
        lock (_acceptedGate)
        {
            _acceptedRanges.Remove(startOffset);
            _acceptedCommits.Remove(startOffset);
        }
    }

    /// <summary>
    /// Commits accepted by <see cref="EnqueueAsync"/> whose completion
    /// has not yet been settled.
    /// <see cref="AzureTableWalStorageProvider.ReconcileAsync"/> drains
    /// it before scanning, so no commit of this worker can land an M-row
    /// over a batch reconciliation is rolling back, or race it for the
    /// same M-row (#3348).
    /// </summary>
    internal WalShardWriteTracker OutstandingCommits { get; } = new();

    // #5843: the outstanding count is released BEFORE the completion is set. The completion
    // runs its continuations asynchronously, so a caller awaiting it can resume on another
    // thread the instant it is set; releasing afterwards let that caller observe the tracker
    // still busy with its own, already-reported commit. Each accepted commit is settled once,
    // so the count is released exactly once, whichever path settles it first.
    private void SettleSuccess(in PhaseTwoCommit commit)
    {
        if (commit.Completion.TryClaimSettle())
        {
            OutstandingCommits.Exit();
            commit.Completion.SetResult();
        }
    }

    private void SettleFault(in PhaseTwoCommit commit, Exception ex)
    {
        if (commit.Completion.TryClaimSettle())
        {
            OutstandingCommits.Exit();
            commit.Completion.SetException(ex);
        }
    }

    /// <summary>
    /// A phase-2 commit's completion, settled at most once (#5843): the settle that claims it
    /// releases the outstanding count and then completes it, so the count is never released
    /// twice and never after a caller could observe the completion.
    /// </summary>
    internal sealed class PhaseTwoCompletion() : TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    {
        private int _settled;

        /// <summary>Claims the one settle of this completion; <see langword="false"/> when it was already claimed.</summary>
        public bool TryClaimSettle() => Interlocked.Exchange(ref _settled, 1) == 0;
    }

    private int _disposed;

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
        _shutdown.Cancel();
        _arrivals.Writer.TryComplete();
        try
        {
            await _drainLoop.ConfigureAwait(false);
        }
        catch
        {
            // Shutdown swallows individual failures - they are already
            // surfaced to the per-commit TCSs.
        }
        _shutdown.Dispose();
    }

    /// <summary>
    /// Maximum number of pending phase-2 commits coalesced into a
    /// single Azure Tables transaction. The transaction action cap is
    /// 100; each committed batch contributes two actions (one
    /// <c>C{startOffset:D19}</c> delete plus one
    /// <c>M{startOffset:D19}</c> add) and one action is reserved for
    /// the shared <c>TAIL</c> upsert, so the per-transaction ceiling
    /// is <c>(100 - 1) / 2 = 49</c> coalesced batches. Under burst
    /// load (e.g. <c>WalMaxPendingBatches</c> raised, many phase-1
    /// transactions completing concurrently) this reduces phase-2
    /// round-trip count by up to 49x without weakening the strict
    /// offset-FIFO invariant - commits are still drained in ascending
    /// start-offset order and the coalesced transaction is itself
    /// atomic.
    /// </summary>
    private const int MaxBatchedManifestRows = 49;

    /// <summary>
    /// The most entry bytes of packed batches one transaction takes. The service allows a
    /// request of 4 MiB, in which binary data is a third longer than it is.
    /// </summary>
    internal const int MaxPackedBytesPerTransaction = 2 * 1024 * 1024;

    private readonly List<PhaseTwoCommit> _batchBuffer = new(MaxBatchedManifestRows);

    private async Task DrainLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (await _arrivals.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
            {
                // Drain everything currently in the channel into the
                // sorted set before committing any of it; this gives
                // the worker a complete-as-of-now view of pending
                // offsets, so a burst of phase-1 completions in
                // reverse-offset order still commits in ascending
                // order.
                while (_arrivals.Reader.TryRead(out var arriving))
                {
                    _pending.Add(arriving);
                }

                // Coalescing window: when configured, wait a short
                // bounded interval after the first arrival so any
                // additional phase-2 commits queued during the
                // window collapse into the same Azure Tables
                // transaction. Gated on the buffer being below the
                // per-transaction ceiling (no point waiting once 49
                // commits are already queued) and on the window
                // being positive (Zero short-circuits to the
                // historical drain-on-first-signal behaviour). It
                // ends early once every append whose rows are being
                // written has arrived. The
                // post-delay TryRead loop folds in arrivals that
                // landed during the wait. OperationCanceledException
                // from Task.Delay falls through to the outer catch.
                if (_coalescingWindow > TimeSpan.Zero && _pending.Count < MaxBatchedManifestRows)
                {
                    if (_phaseOne?.WhenIdleAsync() is not { } arrived)
                    {
                        await Task.Delay(_coalescingWindow, cancellationToken).ConfigureAwait(false);
                    }
                    else if (!arrived.IsCompleted)
                    {
                        await (await Task.WhenAny(arrived, Task.Delay(_coalescingWindow, cancellationToken)).ConfigureAwait(false)).ConfigureAwait(false);
                    }

                    while (_arrivals.Reader.TryRead(out var late))
                    {
                        _pending.Add(late);
                    }
                }

                while (_pending.Count > 0)
                {
                    // Coalesce up to MaxBatchedManifestRows pending
                    // commits into one phase-2 transaction. The
                    // sorted-set min-removal preserves strict
                    // offset-FIFO across the coalesced group; TAIL is
                    // upserted to the highest endOffsetInclusive in
                    // the group because the group is contiguous in
                    // commit order by the strict-ordering invariant.
                    _batchBuffer.Clear();
                    var packedBytes = 0;
                    while (_batchBuffer.Count < MaxBatchedManifestRows && _pending.Count > 0)
                    {
                        var next = _pending.Min!;
                        packedBytes += next.Packed?.Length ?? 0;
                        if (packedBytes > MaxPackedBytesPerTransaction && _batchBuffer.Count > 0)
                        {
                            break;
                        }

                        _pending.Remove(next);
                        _batchBuffer.Add(next);
                    }

                    await CommitBatchAsync(_batchBuffer, cancellationToken).ConfigureAwait(false);

                    // After a commit, drain any new arrivals that
                    // landed during the await before picking the
                    // next minimum; without this a newly-arrived
                    // smaller-offset commit could be skipped while
                    // a larger-offset already-pending commit fires.
                    while (_arrivals.Reader.TryRead(out var late))
                    {
                        _pending.Add(late);
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Shutdown.
        }
        finally
        {
            // Adopt anything still sitting in the channel. WaitToReadAsync
            // observes cancellation before the TryRead loop above ever
            // runs, so a commit enqueued moments before disposal can
            // never have reached _pending - and the fault loop below
            // only walks _pending. Left unadopted, that commit's
            // Completion is never settled at all: EnqueueAsync's caller
            // does not get ObjectDisposedException, it waits forever,
            // across disposal and beyond. DisposeAsync has already
            // completed the writer, so this drains a closed channel and
            // cannot race a further arrival.
            while (_arrivals.Reader.TryRead(out var stranded))
            {
                _pending.Add(stranded);
            }

            // Those offsets are no longer vouched for, exactly as on
            // the commit-failure path - including that path's ordering:
            // discard before faulting, never after, so a caller woken
            // by the ObjectDisposedException below can never observe
            // the worker still vouching for a commit it just abandoned.
            DiscardAcceptedRanges();

            // Fault any commits still pending at shutdown.
            foreach (var leftover in _pending)
            {
                SettleFault(leftover, new ObjectDisposedException(nameof(PhaseTwoWorker)));
            }
            _pending.Clear();
        }
    }

    private async Task CommitBatchAsync(List<PhaseTwoCommit> commits, CancellationToken cancellationToken)
    {
        // commits is non-empty and sorted ascending by StartOffset by
        // construction (SortedSet.Min drains in ascending order).
        // Phase A horizontal-scaling diagnostic: publish the coalesced
        // batch size (number of phase-2 commits about to fold into one
        // manifest transaction) before we issue the round-trip, so the
        // histogram covers both committed and faulted batches. The
        // matching duration histogram is recorded around the actual
        // _submit call below.
        LatticeMetrics.ProviderPhase2BatchSize.Record(commits.Count, _treeTag, _shardTag, _tenantTag);
        if (RefuseSupersededCommits(commits))
        {
            return;
        }

        var highestEndOffset = commits[^1].EndOffsetInclusive;
        var generation = commits[0].Generation;
        var refusedBeforeSubmit = false;
        try
        {
            // The commit fence (issue #5810). Every batch in the group must have been
            // claimed under the fence's current generation, while it held TAIL's ETag;
            // one claimed earlier may overlap a batch another writer committed since,
            // at a different start offset, so it is refused here without a submit.
            ETag? fenceETag = null;
            var fenceTail = -1L;
            if (_fence is not null)
            {
                var fenced = !_fence.TryGetCondition(generation, out fenceETag, out fenceTail);
                for (var i = 1; i < commits.Count && !fenced; i++)
                {
                    fenced = commits[i].Generation != generation;
                }

                if (fenced)
                {
                    refusedBeforeSubmit = true;
                    throw FenceRefusal(cause: null);
                }
            }

            var actions = new List<TableTransactionAction>((commits.Count * 2) + 1);
            for (var i = 0; i < commits.Count; i++)
            {
                if (commits[i].HasCandidateRow)
                {
                    // Delete the candidate-row stamped by phase 0. Atomic
                    // with the M-row insert below: either both land (the
                    // committed-batch invariant holds) or neither does
                    // (the C-row remains, reconciliation re-discovers the
                    // batch as an orphan). The C-row's ETag is unknown
                    // here because the worker did not write it; "*" is
                    // the documented sentinel for an unconditional
                    // delete inside a transaction. Skipped entirely when
                    // the originating AppendBatchAsync ran with
                    // EliminateCandidateRowOnHotPath = true - there is
                    // no C-row to delete in that mode and including the
                    // delete would fail the whole transaction with 404.
                    actions.Add(new TableTransactionAction(
                        TableTransactionActionType.Delete,
                        new AzureTableWalEntity
                        {
                            PartitionKey = _manifestPartitionKey,
                            RowKey = AzureTableWalStorageProvider.BuildCandidateRowKey(commits[i].StartOffset),
                            Offset = commits[i].EndOffsetInclusive,
                            Payload = null,
                        },
                        ETag.All));
                }

                actions.Add(new TableTransactionAction(
                    TableTransactionActionType.Add,
                    new AzureTableWalEntity
                    {
                        PartitionKey = _manifestPartitionKey,
                        RowKey = commits[i].Packed is null
                            ? AzureTableWalStorageProvider.BuildManifestRowKey(commits[i].StartOffset)
                            : AzureTableWalStorageProvider.BuildPackedManifestRowKey(commits[i].StartOffset),
                        Offset = commits[i].EndOffsetInclusive,
                        PayloadBytes = commits[i].PayloadBytes,
                        Payload = commits[i].Packed,
                    }));
            }

            // TAIL is upserted to the highest endOffsetInclusive
            // observed across every commit this worker has durably
            // landed, not just the current coalesced group. Two
            // concurrent <c>AppendBatchAsync</c> calls into the same
            // shard whose phase-0/1 races complete out of
            // start-offset order arrive at the worker in the
            // "wrong" order; the sorted set restores ascending
            // start-offset order *across the pending set*, but the
            // worker can still commit batches as separate phase-2
            // transactions (e.g. when a higher-offset batch arrives
            // while a lower-offset batch is mid-submit, the higher
            // one ends up in its own later commit). If we upserted
            // the current group's max blindly, a later
            // smaller-offset commit would *regress* TAIL by
            // overwriting the higher value already on disk. We
            // instead clamp the persisted TAIL at the high-water
            // mark across this worker's lifetime; the upsert is
            // skipped entirely (no action in the transaction) when
            // the current group's max does not advance the mark.
            var highestCommitted = Interlocked.Read(ref _highestCommittedEndOffset);
            var tailToPersist = Math.Max(Math.Max(highestEndOffset, highestCommitted), fenceTail);
            var tailAdvances = tailToPersist > highestCommitted
                || (highestCommitted == -1L && highestEndOffset >= 0L);
            if (_fence is not null)
            {
                // Fenced: TAIL is written by every commit, conditionally on the ETag the
                // fence holds and never below the value it was observed with, so a writer
                // that moved TAIL since refuses this transaction with 412 (or 409 for a
                // row this instance last saw absent) instead of being lowered by it.
                var tail = new AzureTableWalEntity
                {
                    PartitionKey = _manifestPartitionKey,
                    RowKey = AzureTableWalStorageProvider.TailRowKey,
                    Offset = tailToPersist,
                    Payload = null,
                    // Names this commit, so a replay proof adopts only its own TAIL (#5605 W7).
                    CommitNonce = Guid.NewGuid().ToString("N"),
                };
                actions.Add(fenceETag is { } etag
                    ? new TableTransactionAction(TableTransactionActionType.UpdateReplace, tail, etag)
                    : new TableTransactionAction(TableTransactionActionType.Add, tail));
            }
            else if (tailAdvances)
            {
                actions.Add(new TableTransactionAction(
                    TableTransactionActionType.UpsertReplace,
                    new AzureTableWalEntity
                    {
                        PartitionKey = _manifestPartitionKey,
                        RowKey = AzureTableWalStorageProvider.TailRowKey,
                        Offset = tailToPersist,
                        Payload = null,
                    }));
            }

            var phaseTwoStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            ETag? landedETag = null;
            try
            {
                if (_commitTimeout is { } commitTimeout)
                {
                    // Bound the WAIT on the single coalesced commit so a
                    // stuck Azure Tables transaction (hung socket,
                    // server-side partition stall, or an SDK retry loop
                    // running past the deadline) cannot block the
                    // per-shard drain loop - and therefore every later
                    // commit on the shard - indefinitely. On the deadline
                    // we surface a TimeoutException so the catch below
                    // faults this batch and the still-pending window,
                    // exactly as a transaction error would, leaving
                    // recovery to the sticky-failure resync path.
                    //
                    // The deadline deliberately does NOT cancel the
                    // submit (#3458). Cancelling the SDK call completes
                    // the local task but cannot retract a request the
                    // service already holds, so the transaction can still
                    // land - M-row adds plus the TAIL upsert - after the
                    // producer has been told it failed. The submit keeps
                    // its own token (linked to the worker's lifetime),
                    // runs to a real outcome, and is fenced in
                    // AbandonedSubmits so the post-failure reconcile and
                    // tail read wait for it instead of resyncing
                    // underneath it.
                    var submitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    Task<ETag?> submitTask;
                    try
                    {
                        submitTask = SubmitResolvingReplayAsync(actions, submitCts.Token);
                    }
                    catch
                    {
                        submitCts.Dispose();
                        throw;
                    }

                    try
                    {
                        landedETag = await submitTask.WaitAsync(commitTimeout, cancellationToken).ConfigureAwait(false);
                    }
                    catch (TimeoutException) when (!submitTask.IsCompleted && !cancellationToken.IsCancellationRequested)
                    {
                        LatticeMetrics.ProviderPhase2CommitTimeouts.Add(1, _treeTag, _shardTag, _tenantTag);
                        throw new TimeoutException(
                            $"Phase-2 manifest commit for partition '{_manifestPartitionKey}' exceeded the "
                            + $"{commitTimeout.TotalMilliseconds:F0} ms PhaseTwoCommitTimeout and was abandoned.");
                    }
                    finally
                    {
                        if (submitTask.IsCompleted)
                        {
                            submitCts.Dispose();
                        }
                        else
                        {
                            FenceAbandonedSubmit(submitTask, submitCts, tailAdvances ? tailToPersist : -1L);
                        }
                    }
                }
                else
                {
                    landedETag = await SubmitResolvingReplayAsync(actions, cancellationToken).ConfigureAwait(false);
                }
            }
            finally
            {
                var elapsedMs = System.Diagnostics.Stopwatch.GetElapsedTime(phaseTwoStartTicks).TotalMilliseconds;
                LatticeMetrics.ProviderCommitDuration.Record(
                    elapsedMs,
                    new System.Diagnostics.TagList
                    {
                        _treeTag,
                        _shardTag,
                        LatticeMetrics.PhasePhase2Tag,
                        _pipelinePhaseTwoTag,
                        _tenantTag,
                    });
            }

            // The fence now holds the ETag this commit left on TAIL. A response that did
            // not carry it (a proven replay, whose landed ETag is unknown) invalidates
            // the fence instead, so the next commit cannot be conditioned on a stale one.
            _fence?.Advance(generation, landedETag, tailToPersist);
            if (_retained is not null)
            {
                var landedBytes = 0L;
                for (var i = 0; i < commits.Count; i++)
                {
                    landedBytes += commits[i].PayloadBytes;
                }

                _retained.EndCommit(landedBytes);
            }
            RaiseHighestCommittedEndOffset(tailToPersist);
            PruneAcceptedRanges(tailToPersist);
            ForgetPacked(commits);
            for (var i = 0; i < commits.Count; i++)
            {
                SettleSuccess(commits[i]);
            }
        }
        catch (Exception ex)
        {
            // Any failed or abandoned submit may mean another writer moved TAIL, or that
            // this one's own submit can still land: either way the held ETag can no
            // longer condition a commit, and the batches claimed under it are refused
            // (issue #5810). A refusal before any submit proves neither - nothing was
            // sent, so the fence already describes TAIL - and advancing its generation
            // again would only fence claims made under the current one (issue #6694).
            // For the same reason only the refused group is faulted: the commits still
            // pending were not part of it and may well have been claimed under the
            // current generation, so each is judged when it reaches the head itself.
            if (refusedBeforeSubmit)
            {
                for (var i = 0; i < commits.Count; i++)
                {
                    NoteFailed(commits[i]);
                    DiscardAcceptedRange(commits[i].StartOffset);
                }

                for (var i = 0; i < commits.Count; i++)
                {
                    SettleFault(commits[i], ex);
                }

                return;
            }

            _fence?.Invalidate();
            _retained?.Invalidate();

            // A fenced TAIL write refused with 412 is the commit fence refusing at the
            // store: another writer moved TAIL (issue #5810). Surfaced as the fence's
            // own refusal, a retryable transient (#5605 W7).
            if (_fence is not null && ex is RequestFailedException { Status: 412 })
            {
                ex = FenceRefusal(ex);
            }
            else if (ex is RequestFailedException { Status: 409 or 404 })
            {
                // A manifest conflict the replay proof could not resolve: a resident M row,
                // or a TAIL / C row in a state this commit did not expect. Nothing was
                // written, the batches are recorded below, and the shard's resync decides
                // their outcome, so it is a retryable refusal, never a terminal error that
                // pipelining then hands every later commit on the shard (issue #6689).
                ex = ConflictRefusal(ex);
            }

            // The producer will resync from the persisted TAIL, so the
            // worker can no longer vouch for anything above what it
            // actually committed.
            //
            // Stop vouching BEFORE faulting anyone. That ordering is
            // load-bearing, not cosmetic, and it mirrors the success
            // path above, which likewise prunes the accepted ranges
            // before completing its commits.
            //
            // A caller awaiting EnqueueAsync resumes the moment
            // SettleFault runs below, and its Completion is created
            // with RunContinuationsAsynchronously, so it resumes on the
            // thread pool CONCURRENTLY with the remainder of this catch
            // block rather than after it. Were the discard left below
            // the fault loops, that caller could observe the fault and
            // then call GetHighestOffsetAsync - which folds
            // ContiguousAcceptedEndOffsetInclusive over the persisted
            // TAIL - while the ranges this transaction just failed to
            // write were still in the set, and be handed an offset that
            // is durable nowhere. That is exactly the over-reporting the
            // accepted set exists to prevent (issue #2528), and the
            // caller likeliest to hit the window is the one that just
            // received the fault, because it is the one resyncing.
            DiscardAcceptedRanges();

            // Azure Tables transactions are all-or-nothing, so a
            // failure faults every commit in the coalesced group.
            // Also fault every later still-pending commit - their
            // tail offsets are now stale relative to the recovered
            // TAIL and committing them would silently advance the
            // pointer past a hole the reconciliation step needs to
            // see.
            // Every faulted batch's entry rows have landed (phase 2 follows phase 1),
            // so record each for the reconciliation this fault triggers to settle. A
            // packed batch has none: it is stored with its commit or not at all.
            for (var i = 0; i < commits.Count; i++)
            {
                NoteFailed(commits[i]);
                SettleFault(commits[i], ex);
            }
            foreach (var pending in _pending)
            {
                NoteFailed(pending);
                SettleFault(pending, ex);
            }
            _pending.Clear();
            LatticeMetrics.ProviderRetryExhausted.Add(
                1,
                new System.Diagnostics.TagList
                {
                    _treeTag,
                    _shardTag,
                    LatticeMetrics.PhasePhase2Tag,
                    new KeyValuePair<string, object?>(LatticeMetrics.TagStatus, ResolveProviderStatusTag(ex)),
                    _tenantTag,
                });
        }
    }

    /// <summary>
    /// Refuses, without a submit, every commit in <paramref name="commits"/> claimed under
    /// a fence generation the fence has since left behind, and removes them from the list
    /// (issue #6694). Returns <see langword="true"/> when none remain to commit.
    /// <para>
    /// Such a commit belongs to an append that was still in motion when the shard
    /// resynced - typically one whose flush the grain abandoned on its deadline - and
    /// arrives after the resync reset the fence. Only it is fenced: nothing was submitted,
    /// so the fence, the commits claimed under its current generation, and the worker's
    /// vouching for them are all still sound. Treating it as a failed commit instead
    /// advanced the generation and faulted every healthy commit behind it, each of which
    /// latched the shard into a further resync that fenced the next appends in turn.
    /// </para>
    /// </summary>
    private bool RefuseSupersededCommits(List<PhaseTwoCommit> commits)
    {
        if (_fence is null)
        {
            return false;
        }

        // The generation only ever advances, so a commit carrying any other is fenced for
        // good, whether or not the fence has been filled again since.
        _fence.TryGetGeneration(out var current);

        List<PhaseTwoCommit>? refused = null;
        var kept = 0;
        for (var i = 0; i < commits.Count; i++)
        {
            var commit = commits[i];
            if (commit.Generation == current)
            {
                commits[kept++] = commit;
            }
            else
            {
                (refused ??= []).Add(commit);
            }
        }

        if (refused is null)
        {
            return false;
        }

        commits.RemoveRange(kept, commits.Count - kept);

        // The still-pending commits of the same superseded generation go with them, so
        // none of their ranges is vouched for once a caller wakes to the first fault.
        foreach (var pending in _pending)
        {
            if (pending.Generation != current)
            {
                refused.Add(pending);
            }
        }

        _pending.RemoveWhere(p => p.Generation != current);

        // Their entry rows have landed (phase 2 follows phase 1): each is recorded for the
        // reconciliation of the grain's resync to settle, and none is vouched for any
        // longer, before the first fault can wake a caller (see the failure path's
        // ordering note).
        foreach (var commit in refused)
        {
            NoteFailed(commit);
            DiscardAcceptedRange(commit.StartOffset);
        }

        var refusal = FenceRefusal(cause: null);
        foreach (var commit in refused)
        {
            SettleFault(commit, refusal);
        }

        LatticeMetrics.ProviderRetryExhausted.Add(
            1,
            new System.Diagnostics.TagList
            {
                _treeTag,
                _shardTag,
                LatticeMetrics.PhasePhase2Tag,
                new KeyValuePair<string, object?>(LatticeMetrics.TagStatus, ResolveProviderStatusTag(refusal)),
                _tenantTag,
            });
        return kept == 0;
    }

    /// <summary>
    /// The commit fence's refusal of a phase-2 commit (issue #5810): its batches were
    /// claimed before another writer moved <c>TAIL</c>, or before this instance knew
    /// <c>TAIL</c>, so it is never submitted. It is a retryable transient, never a
    /// terminal error (#5605 W7): the batches' entry rows are durable, and the shard's
    /// resync from storage rolls each forward or back, so, as for a phase-2 commit that
    /// outran its deadline, its outcome is decided by that resync and the write may be
    /// retried.
    /// </summary>
    private TimeoutException FenceRefusal(Exception? cause) =>
        new(
            $"Phase-2 commit for partition '{_manifestPartitionKey}' was refused: its batches were claimed before "
            + "another writer moved TAIL, or before this instance knew TAIL, so they may overlap a batch committed "
            + "since. The shard resyncs from storage, which decides the batches' outcome; the write may be retried "
            + "(issue #5810).",
            cause);

    /// <summary>
    /// A phase-2 commit refused by a <c>409</c> / <c>404</c> conflict that the replay
    /// proof could not resolve as this transaction's own landed attempt (issue #6689).
    /// The transaction is atomic, so nothing it carried was written and nothing
    /// resident was overwritten (#5799); its batches' entry rows are durable and
    /// recorded as failed, and the shard's resync from storage rolls each forward or
    /// back. As for <see cref="FenceRefusal"/>, the outcome is decided by that resync
    /// and the write may be retried. The original conflict is the inner exception.
    /// </summary>
    private TimeoutException ConflictRefusal(Exception cause) =>
        new(
            $"Phase-2 commit for partition '{_manifestPartitionKey}' conflicted with a resident manifest or TAIL row "
            + "that is not provably its own landed attempt, so nothing was written. The shard resyncs from storage, "
            + "which decides the batches' outcome; the write may be retried (issue #6689).",
            cause);

    /// <summary>
    /// Maps a provider exception to a low-cardinality
    /// <see cref="LatticeMetrics.TagStatus"/> tag value. The Azure
    /// Tables SDK surfaces transient and exhausted retries as
    /// <see cref="RequestFailedException"/>; everything else maps to
    /// the catch-all <c>unknown</c> bucket so the tag's cardinality
    /// stays bounded.
    /// </summary>
    internal static string ResolveProviderStatusTag(Exception ex) => ex switch
    {
        RequestFailedException rfe => rfe.Status.ToString(System.Globalization.CultureInfo.InvariantCulture),
        TimeoutException { InnerException: RequestFailedException refused } => refused.Status.ToString(System.Globalization.CultureInfo.InvariantCulture),
        _ => "unknown",
    };

    /// <summary>
    /// Raises <see cref="_highestCommittedEndOffset"/> to at least
    /// <paramref name="endOffset"/>. The mark is written by the drain loop
    /// on a successful commit and by an abandoned submit's continuation
    /// when that submit later lands, so it is only ever raised, never
    /// lowered, and never torn.
    /// </summary>
    private void RaiseHighestCommittedEndOffset(long endOffset)
    {
        var current = Interlocked.Read(ref _highestCommittedEndOffset);
        while (endOffset > current)
        {
            var observed = Interlocked.CompareExchange(ref _highestCommittedEndOffset, endOffset, current);
            if (observed == current)
            {
                return;
            }
            current = observed;
        }
    }

    /// <summary>
    /// Phase-2 submits the worker abandoned on its per-commit deadline that
    /// have not yet reached a real outcome (#3458). An abandoned Azure
    /// Tables transaction may still be on the wire and land after its
    /// callers were faulted, so
    /// <see cref="AzureTableWalStorageProvider.ReconcileAsync"/> and
    /// <see cref="AzureTableWalStorageProvider.GetHighestOffsetAsync"/>
    /// wait for this to drain before they read the shard: resyncing
    /// underneath a live abandoned transaction rewinds the producer beneath
    /// rows the transaction then writes, and the re-driven appends collide
    /// with them. Bounded by the transport's own timeouts and, beyond
    /// that, by the settle cap, which cancels the call.
    /// </summary>
    internal WalShardWriteTracker AbandonedSubmits { get; } = new();

    /// <summary>
    /// Submits a manifest transaction, resolving a failure as a success when
    /// <see cref="_verifyReplay"/> proves the transaction already committed. Two
    /// failures leave that open: a <c>409</c> / <c>404</c> / <c>412</c> on a resend
    /// whose first attempt landed and lost its response (issue #5520), and a fault
    /// whose outcome is unknown - a <c>500 OperationTimedOut</c>, another transient
    /// status, a timeout or a transport fault - for a transaction the service may
    /// have applied (issue #6118). The commit is durable either way, so failing it
    /// would fault every commit in the group and latch the shard's appends. Anything
    /// not proven, including a manifest row that records a different batch, rethrows
    /// the original failure, so a genuine conflict still surfaces and nothing is
    /// overwritten. An unproven unknown outcome that lands later cannot commit past a
    /// resync: its <c>TAIL</c> write is conditional on an ETag the resync's
    /// reconciliation re-stamps (issue #5825).
    /// </summary>
    private async Task<ETag?> SubmitResolvingReplayAsync(IReadOnlyList<TableTransactionAction> actions, CancellationToken cancellationToken)
    {
        try
        {
            return await _submit(actions, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception fault) when (_verifyReplay is not null && MayHaveCommitted(fault, cancellationToken))
        {
            var proof = await ProveReplayAsync(actions, cancellationToken).ConfigureAwait(false);
            if (!proof.Proven)
            {
                throw;
            }

            LatticeMetrics.ProviderIdempotentReplays.Add(
                1,
                new System.Diagnostics.TagList
                {
                    _treeTag,
                    _shardTag,
                    LatticeMetrics.PhasePhase2Tag,
                    _tenantTag,
                });

            // Proven durable. The proof read TAIL; when it is still the row this
            // transaction wrote - its value and its commit nonce - its ETag conditions the
            // next commit as the landed attempt's response would have (#5605 W7).
            // Otherwise it is unknown, and the fence is invalidated (issue #5810).
            return proof.TailETag;
        }
    }

    /// <summary>How many times the replay proof is attempted when its reads fault transiently.</summary>
    internal const int ReplayProofMaxAttempts = 3;

    /// <summary>
    /// Whether <paramref name="fault"/> leaves open that the transaction committed: a
    /// conflict a resend of a landed attempt answers, or a fault whose outcome is
    /// unknown. The worker's own cancellation (the settle cap, or disposal) is neither.
    /// </summary>
    private static bool MayHaveCommitted(Exception fault, CancellationToken cancellationToken) =>
        fault is RequestFailedException { Status: 409 or 404 or 412 }
        || (!cancellationToken.IsCancellationRequested && AzureTableWalStorageProvider.MayHaveLanded(fault));

    /// <summary>
    /// Runs <see cref="_verifyReplay"/>, retrying up to <see cref="ReplayProofMaxAttempts"/>
    /// times when its reads fault transiently: the brown-out that left the commit's
    /// outcome unknown is likely to fault the first read-back too (issue #6118). A read
    /// that keeps faulting, or faults definitively, proves nothing.
    /// </summary>
    private async Task<PhaseTwoReplayProof> ProveReplayAsync(
        IReadOnlyList<TableTransactionAction> actions,
        CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await _verifyReplay!(actions, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception readFault) when (!cancellationToken.IsCancellationRequested
                && (readFault is RequestFailedException || AzureTableWalStorageProvider.MayHaveLanded(readFault)))
            {
                if (attempt >= ReplayProofMaxAttempts || !AzureTableWalStorageProvider.MayHaveLanded(readFault))
                {
                    return default;
                }
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50 * attempt), cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Fences a submit the worker stopped waiting for: records it in
    /// <see cref="AbandonedSubmits"/> until it completes, arms the settle
    /// cap on its token, and, if it turns out to have landed, raises the
    /// TAIL high-water mark to <paramref name="landedTail"/> so no later
    /// commit upserts TAIL beneath what it wrote. The continuation also
    /// observes the task's fault so it cannot surface as an unobserved
    /// task exception. It is fire-and-forget and never blocks the drain
    /// loop.
    /// </summary>
    private void FenceAbandonedSubmit(Task submitTask, CancellationTokenSource submitCts, long landedTail)
    {
        AbandonedSubmits.Enter();
        try
        {
            submitCts.CancelAfter(_abandonedSubmitSettleCap);
        }
        catch (ObjectDisposedException)
        {
            // Unreachable in practice: the CTS is owned here until the
            // continuation below disposes it.
        }

        _ = submitTask.ContinueWith(
            (t, state) =>
            {
                _ = t.Exception;
                // A late landing adds rows no cached retained total accounts for.
                _retained?.Invalidate();
                if (t.IsCompletedSuccessfully && landedTail >= 0L)
                {
                    RaiseHighestCommittedEndOffset(landedTail);
                }
                ((CancellationTokenSource)state!).Dispose();
                AbandonedSubmits.Exit();
            },
            submitCts,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>
    /// Phase-2 commit work item. Carries the offsets the manifest row
    /// + TAIL pointer encode, plus the caller's <see cref="TaskCompletionSource"/>
    /// the worker signals on durable commit. Equality is by start
    /// offset alone so the sorted set treats two commits sharing a
    /// start offset as duplicates (which would be a phase-1
    /// invariant violation upstream; defensive only).
    /// <see cref="Packed"/> holds the entries of a packed batch.
    /// </summary>
    internal readonly record struct PhaseTwoCommit(
        long StartOffset,
        long EndOffsetInclusive,
        bool HasCandidateRow,
        long PayloadBytes,
        PhaseTwoCompletion Completion,
        long Generation = 0L,
        byte[]? Packed = null);

    /// <summary>
    /// <see cref="IComparer{T}"/> that orders
    /// <see cref="PhaseTwoCommit"/> values by <c>StartOffset</c>; lets
    /// the <see cref="SortedSet{T}"/> act as a min-heap keyed on the
    /// strict offset-FIFO invariant.
    /// </summary>
    private sealed class PhaseTwoCommitByStartOffset : IComparer<PhaseTwoCommit>
    {
        public static readonly PhaseTwoCommitByStartOffset Instance = new();

        public int Compare(PhaseTwoCommit x, PhaseTwoCommit y) =>
            x.StartOffset.CompareTo(y.StartOffset);
    }
}
