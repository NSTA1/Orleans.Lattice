using System.Buffers;
using System.Diagnostics;
using Microsoft.Extensions.Options;
using Orleans.Runtime;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Per-shard write-ahead-log grain. Stores every captured
/// <see cref="WalRecord"/> destined for downstream shippers in a
/// monotonically-sequenced, append-only log via the configured
/// <see cref="IWalStorageProvider"/>. The append is the commit point -
/// a WAL failure surfaces to the originating writer rather than being
/// silently dropped.
/// <para>
/// Grain key format: <c>{treeId}/{partition}</c>. The foreground commit-log
/// writer hashes <see cref="WalRecord.Key"/> modulo
/// <see cref="LatticeOptions.WalPartitions"/> to pick the partition.
/// </para>
/// <para>
/// Implements the turn-safe batching protocol from the WAL design doc
/// (§4): callers receive a per-call <see cref="TaskCompletionSource{TResult}"/>
/// that completes once the containing batch is durably persisted by the
/// configured <see cref="IWalStorageProvider"/>. Batch limits
/// (<see cref="LatticeOptions.WalMaxBatchEntries"/> and
/// <see cref="LatticeOptions.WalMaxBatchBytes"/>) flush the
/// current batch before enqueueing an entry that would overflow it.
/// Up to <see cref="LatticeOptions.WalMaxPendingBatches"/> flushes can
/// be in-flight against the provider simultaneously - offset assignment
/// remains serialised under the grain turn so dense offsets are preserved
/// by construction, but each flush's <c>AppendBatchAsync</c> call runs
/// independently so the writer-side burst absorption is no longer capped
/// at <c>1 / provider_latency</c>. The default
/// (<see cref="LatticeOptions.DefaultWalMaxPendingBatches"/> = 16) is the
/// measured Azure Tables Standard sweet spot at the c2-iii operating
/// point; setting it to <c>1</c> restores the historical single-in-flight
/// protocol bit-for-bit.
/// On flush failure the affected batch's offsets are rolled back, every
/// TCS in the failed batch is faulted, and every later in-flight + the
/// currently-accumulating pending batch is faulted with the same
/// exception (their offsets are now stale). The grain re-synchronises
/// <c>_nextOffset</c> from <see cref="IWalStorageProvider.GetHighestOffsetAsync"/>
/// before re-opening for new appends so the dense-offset invariant
/// against the provider is restored even when later concurrent flushes
/// had already committed against now-orphaned offset windows.
/// </para>
/// <para>
/// Pinned to random placement rather than the Orleans default
/// (resource-optimised), for the burst-activation reason given on
/// <see cref="ShardRootGrain"/>.
/// </para>
/// </summary>
[Orleans.Placement.RandomPlacement]
internal sealed partial class WalShardGrain(
    IGrainContext context,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    LatticeOptionsResolver optionsResolver,
    ILatticeMergeModeResolver modeResolver,
    ILatticeOriginClusterIdResolver clusterIdResolver,
    IWalRecordEncoder encoder,
    [PersistentState("wal-floor", LatticeOptions.StorageProviderName)] IPersistentState<WalShardFloorState> floorState,
    IWalClockFloorGate floorGate,
    WalUsageScanLimiter? usageScanLimiter = null) : IWalShardGrain, IWalClockFloorCapable, IGrainBase
{
    /// <summary>
    /// Upper bound on the number of <see cref="WalRecord"/> entries accepted by a
    /// single <see cref="AppendBatchAsync"/> call. The method pre-allocates
    /// per-entry working arrays sized to <c>entries.Count</c> before doing any
    /// work, so an unbounded count would let a caller reserve arbitrarily large
    /// arrays up front (memory-exhaustion risk). <c>IWalShardGrain</c> is an
    /// internal grain reached only via the WAL/replication pipeline, so this is a
    /// defence-in-depth guard; the ceiling is generous enough that no legitimate
    /// coalesced batch from <see cref="WalCommitLogWriter"/> can reach it.
    /// </summary>
    private const int MaxAppendBatchEntries = 1 << 20;

    private string _treeId = "";
    private int _shardIndex;
    private IWalStorageProvider _provider = null!;
    private long _nextOffset;

    /// <summary>
    /// The highest offset this activation knows the provider stores: the provider's
    /// highest offset at activation and at every post-failure resync, raised by every
    /// acknowledged flush. Mutated under <see cref="_stateGate"/>.
    /// <para>
    /// The read watermark never passes it + 1 (issue #4621). A recovering allocator
    /// - a reactivation, or the post-failure resync - resumes at the provider's
    /// highest offset + 1, so an offset above every stored entry can be issued again.
    /// A trailing hole left by an abandoned flush that settled without landing is
    /// exactly such an offset: were a reader shown past it, a reissued write could
    /// land below that reader's cursor. A hole is exposed only once something has
    /// landed above it, after which no recovery can reissue it.
    /// </para>
    /// </summary>
    private long _highestStored = -1;
    private bool _initialized;

    /// <summary>
    /// Placement version this activation resolved its <see cref="_provider"/>
    /// against (read fresh from the durable WAL placement pin at activation).
    /// Carried through <see cref="QuiesceForMoveAsync"/> so a move coordinator
    /// working from a stale view aborts rather than quiescing an activation that
    /// has already re-resolved against a <em>newer</em> placement. A lagging
    /// activation (older version) is still safe to quiesce - see the comment in
    /// <see cref="QuiesceForMoveAsync"/>.
    /// </summary>
    private long _placementVersion;

    /// <summary>
    /// Provider catalog key this activation's <see cref="_provider"/> was
    /// resolved under (<see cref="IWalStorageProviderCatalog.DefaultProviderKey"/>
    /// for the baseline / legacy resolver path). Reported back to the move
    /// coordinator for its audit receipt.
    /// </summary>
    private string _providerKey = IWalStorageProviderCatalog.DefaultProviderKey;

    /// <summary>
    /// The storage pressure tallies of the account <see cref="_provider"/>
    /// writes (epic #6907, item #6909), resolved whenever the provider is, or
    /// <see langword="null"/> when the silo registers no
    /// <see cref="StorageTargetResolver"/>. Every append provider call is
    /// recorded against it as a foreground call.
    /// </summary>
    private StoragePressureTally? _storagePressure;

    /// <summary>
    /// When <see langword="true"/>, this activation is fenced for an in-progress
    /// administrative placement move: new appends are refused with
    /// <see cref="LatticeWalQuiescingException"/> so the move coordinator can
    /// copy a stable source tail and flip the placement pin without racing a
    /// concurrent writer. Raised by <see cref="QuiesceForMoveAsync"/>, and at
    /// activation when the placement pin carries a live durable move fence for
    /// this partition's provider (issue #4525), so an activation that replaces a
    /// lost fenced one is fenced too. Mutated and read under <see cref="_stateGate"/>.
    /// </summary>
    private bool _moveFenced;

    /// <summary>
    /// <see cref="Stopwatch.GetTimestamp"/> deadline after which a fenced
    /// activation self-heals (deactivates so the next activation re-resolves
    /// placement from the durable pin) on the next append, bounding the outage
    /// if a move coordinator fails mid-move. Mutated and read under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private long _fenceDeadlineTicks;

    /// <summary>
    /// Provider work this activation stopped waiting for but that may still land
    /// a write: the FlushAsync of every slot the drain budget force-faulted, and
    /// every provider call a flush deadline abandoned. Neither is acknowledged,
    /// but a write that lands after a move quiesce read the source tail would sit
    /// above the copied range, readable on the source and reissued by the target
    /// (issue #4525). <see cref="QuiesceForMoveAsync"/> therefore refuses to
    /// report a stable tail while any of it is outstanding. Mutated and read
    /// under <see cref="_stateGate"/>; completed entries are pruned lazily.
    /// </summary>
    private readonly List<Task> _outstandingProviderWork = new();

    /// <summary>The provider <see cref="_abandonedWindows"/> was resolved for.</summary>
    private IWalStorageProvider? _abandonedWindowsProvider;

    /// <summary>
    /// This shard's abandoned flush windows (issue #4621); see
    /// <see cref="WalAbandonedFlushRegistry"/>.
    /// </summary>
    private WalAbandonedFlushRegistry.ShardWindows? _abandonedWindows;

    /// <summary>
    /// Cached <see cref="LatticeMetrics.TagTree"/> tag bound to this
    /// activation's <see cref="_treeId"/>. Reused on every WAL hot-path
    /// metric record to avoid per-record <see cref="KeyValuePair{TKey, TValue}"/>
    /// construction. Initialised in <see cref="OnActivateAsync"/> once
    /// the key has been parsed.
    /// </summary>
    private KeyValuePair<string, object?> _treeTag;

    /// <summary>
    /// Cached derived owning-tenant tag for the same instruments as
    /// <see cref="_treeTag"/>. Classified once at activation, so the WAL
    /// append hot path pays nothing for the dimension.
    /// </summary>
    private KeyValuePair<string, object?> _tenantTag;

    /// <summary>
    /// Cached <see cref="LatticeMetrics.TagShard"/> tag bound to this
    /// activation's <see cref="_shardIndex"/>. Same allocation-free
    /// rationale as <see cref="_treeTag"/>.
    /// </summary>
    private KeyValuePair<string, object?> _shardTag;

    /// <summary>
    /// Cached <see cref="LatticeMetrics.TagWalPartitions"/> tag bound
    /// to this activation's effective <see cref="LatticeOptions.WalPartitions"/>
    /// setting. Resolved once on activation rather than per record so
    /// the WAL hot-path metric calls remain allocation-free. The plan's
    /// Phase A attribution sweep pivots on this tag (and on
    /// <see cref="_walMaxPendingBatchesTag"/>) to distinguish runs in
    /// a single Prometheus / dashboard query.
    /// </summary>
    private KeyValuePair<string, object?> _walPartitionsTag;

    /// <summary>
    /// Cached <see cref="LatticeMetrics.TagWalMaxPendingBatches"/> tag
    /// bound to this activation's effective
    /// <see cref="LatticeOptions.WalMaxPendingBatches"/> setting. Same
    /// activation-cached, allocation-free pattern as
    /// <see cref="_walPartitionsTag"/>; pivots the Phase A WAL
    /// instruments across in-flight-flush ceilings.
    /// </summary>
    private KeyValuePair<string, object?> _walMaxPendingBatchesTag;

    // Pending state shape after the zero-copy provider hand-off:
    // each pending entry contributes one pre-encoded payload segment
    // (carrying the bytes the canonical IWalRecordEncoder produced at
    // append time) and one parallel offset slot. The encoded bytes are
    // the same bytes the storage provider will see - the grain pays
    // exactly one encode per append rather than one for the byte budget
    // and a second one inside the provider.
    private List<ArraySegment<byte>> _pendingSegments = new();
    private List<long> _pendingOffsets = new();
    private List<TaskCompletionSource<long>> _pendingAcks = new();
    private long _pendingBatchSizeBytes;

    /// <summary>
    /// Ordered chain of in-flight flushes, oldest at the head. Each
    /// entry carries the offset window it owns and the ack TCSs parked
    /// against it. Offset assignment under the grain turn guarantees the
    /// windows are strictly increasing and non-overlapping.
    /// </summary>
    private readonly LinkedList<InFlightFlush> _inFlight = new();

    /// <summary>
    /// Gate covering every mutation of <see cref="_inFlight"/> and the
    /// pending-batch fields, plus reads that drive control flow off
    /// those fields. Under Orleans the grain-turn TaskScheduler already
    /// serialises continuations so the gate is uncontested; under unit
    /// tests there is no such scheduler and two <c>FlushAsync</c>
    /// continuations can run concurrently on threadpool threads, so the
    /// gate is required for correctness. Held only for the duration of
    /// a state mutation, never across an <c>await</c>.
    /// </summary>
    private readonly Lock _stateGate = new();

    /// <summary>
    /// Per-grain free-list of recycled segment-list batch buffers.
    /// Eliminates the per-flush
    /// <c>new List&lt;ArraySegment&lt;byte&gt;&gt;()</c> allocation in the
    /// steady-state hot path. Accessed only under
    /// <see cref="_stateGate"/>; the pre-existing gate makes a separate
    /// pool lock unnecessary. Depth is capped at
    /// <see cref="MaxPoolDepth"/> so a transient burst of concurrent
    /// flushes does not pin large buffers indefinitely.
    /// </summary>
    private readonly Stack<List<ArraySegment<byte>>> _segmentListPool = new();

    /// <summary>
    /// Per-grain free-list of recycled offset-list batch buffers.
    /// Same shape and invariants as <see cref="_segmentListPool"/>.
    /// </summary>
    private readonly Stack<List<long>> _offsetListPool = new();

    /// <summary>
    /// Per-grain free-list of recycled ack-TCS buffers. Same shape and
    /// invariants as <c>_batchListPool</c>. The lists themselves
    /// only ever hold strong references to TCSs that have been moved
    /// elsewhere (into an in-flight slot's <c>Acks</c>) before the list
    /// is returned, so recycling does not extend TCS lifetimes.
    /// </summary>
    private readonly Stack<List<TaskCompletionSource<long>>> _ackListPool = new();

    /// <summary>
    /// Maximum number of pooled lists retained per type. Bounded so a
    /// short burst at <see cref="LatticeOptions.WalMaxPendingBatches"/>
    /// concurrency does not pin lists across longer idle periods. The
    /// value is one greater than the largest practical
    /// <c>WalMaxPendingBatches</c> the design contemplates today, so
    /// the steady state under any reasonable cap allocates zero new
    /// lists after warm-up.
    /// </summary>
    private const int MaxPoolDepth = 16;

    /// <summary>
    /// Sticky failure latched the moment any flush in the chain fails.
    /// Until cleared by the post-failure resync, new appends short-circuit
    /// with this exception so a fault that already faulted later windows
    /// is not silently masked by a fresh successful append claiming
    /// offsets the provider may still hold from the orphaned windows.
    /// </summary>
    private Exception? _stickyFailure;

    /// <summary>
    /// Per-grain cancellation source signalled at deactivation entry
    /// by <see cref="OnDeactivateAsync"/> so every in-flight flush's
    /// provider call observes drain cancellation immediately rather than
    /// waiting for its own per-flush <see cref="LatticeOptions.WalFlushTimeout"/>
    /// deadline to fire. Constructed in
    /// <see cref="OnActivateAsync(CancellationToken)"/> /
    /// <see cref="InitializeForTestingAsync"/> at activation time so the
    /// source is available to link into every per-flush deadline CTS in
    /// <see cref="FlushAsync"/> (a deactivation that races a flush's
    /// deadline construction signals the already-linked token rather
    /// than missing the link). A co-operative provider (any
    /// implementation that observes its <see cref="CancellationToken"/>)
    /// gives up promptly when the drain is signalled; an un-cooperative
    /// provider's slot is force-faulted by the
    /// <see cref="LatticeOptions.WalDrainBudget"/> ceiling after the
    /// natural drain has had a chance to settle. Never explicitly
    /// disposed - a force-faulted FlushAsync's body may still be alive
    /// when deactivation returns, and
    /// <see cref="CancellationTokenSource.Token"/> throws
    /// <see cref="ObjectDisposedException"/> after disposal. The CTS is
    /// a small heap object that the GC reclaims with the activation.
    /// </summary>
    private CancellationTokenSource? _drainCts;

    /// <summary>
    /// Compiled-out diagnostic trace. Enabled by defining the
    /// <c>LATTICE_DIAG</c> preprocessor symbol on the build (e.g.
    /// <c>dotnet build /p:LatticeDiag=true</c>); emits a single line
    /// per flush lifecycle event with the slot's offset window and the
    /// thread id, so flush ordering can be reconstructed from the test
    /// output stream when the WAL turn-safe batching protocol is
    /// changed. Zero overhead in release builds because the method
    /// body is elided by <see cref="ConditionalAttribute"/>.
    /// </summary>
    [Conditional("LATTICE_DIAG")]
    private static void Trace(string message)
    {
        Console.WriteLine($"[WAL t{Environment.CurrentManagedThreadId,3}] {message}");
    }

    /// <inheritdoc />
    IGrainContext IGrainBase.GrainContext => context;

    /// <summary>
    /// Per-call <see cref="LatticeOptions"/> resolved from the injected
    /// <see cref="IOptionsMonitor{TOptions}"/>. Resolving on every read
    /// (rather than capturing on activation) is the
    /// <c>BPlusTree/Grains/*Grain.cs</c> convention - it lets operators
    /// retune <see cref="LatticeOptions.WalMaxBatchEntries"/> and
    /// <see cref="LatticeOptions.WalMaxBatchBytes"/> at runtime without
    /// recycling the activation.
    /// </summary>
    private LatticeOptions Options => optionsMonitor.Get(_treeId);

    /// <summary>
    /// Recovers <c>_nextOffset</c> from the configured
    /// <see cref="IWalStorageProvider"/> on activation. The contract
    /// requires offsets to be dense and gap-free, so
    /// <c>_nextOffset = GetHighestOffsetAsync() + 1</c> is sufficient.
    /// </summary>
    public async Task OnActivateAsync(CancellationToken cancellationToken)
    {
        var key = context.GrainId.Key.ToString();
        if (string.IsNullOrEmpty(key))
        {
            throw new InvalidOperationException(
                $"{nameof(WalShardGrain)} activation key is empty; expected '{{treeId}}/{{partition}}'.");
        }

        var slash = key.LastIndexOf('/');
        if (slash <= 0 || slash >= key.Length - 1)
        {
            throw new InvalidOperationException(
                $"{nameof(WalShardGrain)} activation key '{key}' is not in the expected '{{treeId}}/{{partition}}' format.");
        }

        _treeId = key[..slash];
        if (!int.TryParse(key.AsSpan(slash + 1), out _shardIndex) || _shardIndex < 0)
        {
            throw new InvalidOperationException(
                $"{nameof(WalShardGrain)} activation key '{key}' has a non-integer or negative shard index suffix.");
        }

        var (metricTreeId, walPartitions) = await optionsResolver.ResolveWalActivationMetadataAsync(_treeId);
        _treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, metricTreeId);
        _tenantTag = LatticeTenantLabel.ForTree(_treeId);
        _shardTag = new KeyValuePair<string, object?>(LatticeMetrics.TagShard, _shardIndex);

        var options = optionsMonitor.Get(_treeId);
        // Resolve WalPartitions through the tree-registry pin so the metric
        // tag reflects the routing-truth shape used by WalCommitLogWriter and
        // the activation-time materialiser, not the live IOptionsMonitor value
        // that may have drifted since the tree was registered.
        //
        // This deliberately uses a pure activation metadata read
        // rather than the full ResolveAsync. ResolveAsync performs lazy
        // first-use seeding: when the registry row is absent it calls
        // RegisterAsync to create one. A WAL shard can activate *after* a
        // tree has been purged (the purge's own writes keep the WAL alive
        // past the registry unregister), and seeding from that activation
        // re-creates the row, resurrecting the purged tree so TreeExistsAsync
        // reports it as still present. An activation that only needs a metric
        // tag must never mutate the registry.
        // Phase A attribution tags. The values are captured once at
        // activation; if the operator retunes WalMaxPendingBatches
        // through IOptionsMonitor while activations are live, existing
        // activations continue to emit the value they activated under
        // (the WAL hot-path code already resolves WalMaxBatchEntries /
        // WalMaxBatchBytes per call, which is the documented dynamic-
        // tunability contract; the activation-cached tag is a deliberate
        // cardinality bound that prevents a high-frequency option toggle
        // from polluting the metric series). WalPartitions is tree-
        // immutable by virtue of the registry pin, so the activation-
        // cached tag matches the routing shape for the lifetime of the
        // tree.
        _walPartitionsTag = new KeyValuePair<string, object?>(
            LatticeMetrics.TagWalPartitions, walPartitions);
        _walMaxPendingBatchesTag = new KeyValuePair<string, object?>(
            LatticeMetrics.TagWalMaxPendingBatches, options.WalMaxPendingBatches);

        // Resolve the provider through the durable per-partition WAL placement
        // pin (read fresh from the registry at activation - never on the append
        // hot path; the resolved provider is cached in _provider for the
        // activation lifetime). The default-key path preserves the legacy
        // LatticeOptions.WalStorageProvider resolver exactly; a partition pinned
        // to a named catalog key that this silo cannot resolve fails closed.
        //
        // The same read carries the partition's durable move fence (issue
        // #4525). The in-memory fence QuiesceForMoveAsync raises dies with its
        // activation, so a move that is still copying this partition must fence
        // this activation too, or it would acknowledge an append the copy never
        // saw and the flip would strand it. A lapsed fence has already been
        // released by the resolver, which then resolved from the pin the release
        // returned.
        var resolution = await optionsResolver.ResolveWalShardPlacementAsync(_treeId, _shardIndex).ConfigureAwait(true);
        _provider = resolution.Provider;
        _placementVersion = resolution.PlacementVersion;
        _providerKey = resolution.ProviderKey;
        _storagePressure = StoragePressureRecorder.ForWalProvider(context.ActivationServices, _provider, _providerKey);
        if (_provider is IWalStorageClusterBinding clusterBound && context.ActivationServices is { } services)
        {
            clusterBound.BindCluster(services);
        }

        if (resolution.FenceExpiresUtcTicks is { } fenceExpiresUtcTicks)
        {
            var remaining = TimeSpan.FromTicks(Math.Max(0, fenceExpiresUtcTicks - TimeProvider.System.GetUtcNow().UtcTicks));
            lock (_stateGate)
            {
                _moveFenced = true;
                _fenceDeadlineTicks = SaturatingStopwatchDeadlineTicks(Stopwatch.GetTimestamp(), remaining);
            }
            Trace($"move.fence.durable tree={_treeId} shard={_shardIndex} remaining={remaining}");
        }
        // Reconcile any half-committed state a multi-phase backend
        // (e.g. Azure Table's per-batch partition + manifest layout)
        // may have left from a previous activation's crash between
        // commit phases, so GetHighestOffsetAsync's observable tail is
        // the actual durable tail before the grain accepts appends.
        // Single-transaction backends inherit the interface's default
        // no-op implementation.
        // Ordering (issue #5825): reconciliation also fences a predecessor
        // activation's late commits (the Azure Table provider rewrites its
        // tail), so it must complete before the tail read below and before
        // any read is served. Here that holds by construction: no call,
        // interleaving or not, reaches the grain until activation completes.
        var abandonedEndBeforeRead = UnsettledAbandonedEnd();
        await _provider.ReconcileAsync(_treeId, _shardIndex, cancellationToken).ConfigureAwait(true);
        var highest = await _provider.GetHighestOffsetAsync(_treeId, _shardIndex, cancellationToken).ConfigureAwait(true);
        _nextOffset = RecoveredNextOffsetPastAbandoned(highest, abandonedEndBeforeRead);
        // Epic #5605: everything below the recovered head may have been appended
        // unstamped before this activation, so the watermark restarts just below it.
        _unstampedWatermark = _nextOffset - 1;
        ResetUnstampedKeys(_nextOffset);
        ResetLeafAuthors(_nextOffset);
        ResetReadZonesLocked();
        ResetReadCacheLocked();
        _highestStored = highest;
        InitializeClockFloor();
        // Construct the per-activation drain cancellation source up-front
        // so every FlushAsync (including the very first one) can link
        // its per-flush deadline to a stable token. A deactivation that
        // races a flush's deadline construction signals this already-
        // linked token rather than missing the link.
        _drainCts = new CancellationTokenSource();
        _initialized = true;
    }

    /// <summary>
    /// Drains every in-flight flush and any pending batch before
    /// returning, so a graceful deactivation never leaves callers
    /// observing a hung <see cref="TaskCompletionSource{TResult}"/>.
    /// <para>
    /// Bounded by <see cref="LatticeOptions.WalDrainBudget"/>: at
    /// drain entry the per-grain <see cref="_drainCts"/> is signalled
    /// so every in-flight provider call's linked deadline cancels
    /// immediately (co-operative providers give up promptly), the
    /// natural settle is awaited for up to the budget, and any slot
    /// that has not unlinked within the budget is force-faulted so
    /// the activation can finish tearing down. The
    /// <see cref="Orleans.Lattice.LatticeMetrics.WalShardDrainBudgetExpirations"/>
    /// counter and the
    /// <see cref="Orleans.Lattice.LatticeMetrics.WalShardDrainBudgetForceFaultedSlots"/>
    /// histogram attribute every budget-driven force-fault to the
    /// affected <c>(tree, shard)</c>.
    /// </para>
    /// </summary>
    public async Task OnDeactivateAsync(DeactivationReason reason, CancellationToken cancellationToken)
    {
        // Deactivation-time diagnostic: record _inFlight.Count at
        // deactivation time, ONCE per deactivation, BEFORE we attempt
        // to drain. A non-zero observation means the activation is
        // being torn down with in-flight flushes still pending - the
        // slot population that defines the residual phase-1/activation
        // wedge fingerprint ("mid-call deactivation orphans").
        // Combined with a successor activation's
        // WalFlushPreflightTimeouts, a non-zero deactivate observation
        // immediately followed by a preflight timeout on the same
        // (tree, shard) is the smoking gun for the
        // mid-deactivation-orphan hypothesis.
        long inFlightAtDeactivate;
        lock (_stateGate)
        {
            inFlightAtDeactivate = _inFlight.Count;
        }
        LatticeMetrics.WalShardDeactivateInFlight.Record(inFlightAtDeactivate, _treeTag, _shardTag, _tenantTag);
        if (inFlightAtDeactivate > 0)
        {
            Trace($"deactivate.inflight count={inFlightAtDeactivate} reason={reason}");
        }

        // Signal drain cancellation before awaiting the chain so
        // every in-flight flush's provider call observes the
        // cancellation immediately rather than waiting for its own
        // per-flush WalFlushTimeout deadline to fire. A co-operative
        // provider (any IWalStorageProvider implementation that observes
        // its CancellationToken) gives up promptly; an un-cooperative
        // provider's slot is force-faulted by the WalDrainBudget
        // ceiling below. The drain CTS is the per-activation source
        // constructed at OnActivateAsync / InitializeForTestingAsync
        // time so every FlushAsync has already linked its per-flush
        // deadline against it - signalling here cancels every linked
        // token in one shot regardless of when the flush started.
        // Not disposed here: a force-faulted FlushAsync may still be
        // alive (its body is unobserved but its deadline-construction
        // continuation might read the token), and CancellationTokenSource.Token
        // throws ObjectDisposedException after Dispose. The CTS is a
        // small heap object the GC reclaims with the activation.
        _deactivatingForShutdown = reason.ReasonCode == DeactivationReasonCode.ShuttingDown;
        _drainCts?.Cancel();

        await DrainInFlightAsync(Options.WalDrainBudget).ConfigureAwait(true);

        bool hasPending;
        lock (_stateGate)
        {
            hasPending = _pendingSegments.Count > 0;
        }
        if (hasPending)
        {
            StartFlush();
            // A second bounded drain for the follow-on flush
            // started above. The budget is fresh because the
            // post-pending flush is a logically separate batch and
            // the SIGTERM-bound contract is "FINAL emits within
            // bounded time of the SIGTERM" - sharing the original
            // budget would silently shorten the second drain.
            await DrainInFlightAsync(Options.WalDrainBudget).ConfigureAwait(true);
        }
    }

    /// <summary>
    /// Computes a Stopwatch-tick deadline <paramref name="span"/> after
    /// <paramref name="startTicks"/>, saturating at <c>long.MaxValue</c> so an
    /// extreme span cannot overflow the cast to a negative (past) deadline. Both
    /// the in-flight drain budget (<c>LatticeOptions.WalDrainBudget</c>) and the
    /// placement-move quiesce lease use it: a negative deadline would make the
    /// drain loop force-fault every in-flight slot on its first check, and would
    /// make the move fence read as already expired on its first check - each the
    /// exact opposite of the effectively-unbounded grace the extreme value
    /// expresses.
    /// </summary>
    internal static long SaturatingStopwatchDeadlineTicks(long startTicks, TimeSpan span)
    {
        var deltaTicks = span.TotalSeconds * Stopwatch.Frequency;
        return deltaTicks >= long.MaxValue - startTicks
            ? long.MaxValue
            : startTicks + (long)deltaTicks;
    }

    /// <summary>
    /// Awaits every in-flight flush in chronological order, swallowing
    /// individual failures because they are already surfaced to their
    /// respective ack TCSs (and to <see cref="_stickyFailure"/>).
    /// Bounded by <paramref name="budget"/>; on expiry, force-faults
    /// every slot that has not yet unlinked so the activation can
    /// finish tearing down within bounded time of the SIGTERM.
    /// </summary>
    private async Task DrainInFlightAsync(TimeSpan budget)
    {
        // Snapshot the current chain so the force-fault path below has
        // a stable list to iterate over - new appends can race in only
        // on a different grain turn and the deactivation contract gives
        // them the same sticky-failure short-circuit a normal flush
        // failure does. The natural-drain loop reads the head pointer
        // per iteration so any slot that does settle naturally is still
        // unlinked by its own FlushAsync.finally and not by this method.
        var startTicks = Stopwatch.GetTimestamp();
        var deadlineTicks = budget == Timeout.InfiniteTimeSpan
            ? long.MaxValue
            : SaturatingStopwatchDeadlineTicks(startTicks, budget);

        while (true)
        {
            Task? head;
            lock (_stateGate)
            {
                head = _inFlight.First?.Value.Task;
            }
            if (head is null)
            {
                return;
            }

            // Bound the per-head wait by the remaining budget. A budget
            // of InfiniteTimeSpan reproduces the historical unbounded
            // await; a finite budget gives the natural drain a chance
            // to settle but falls through to the force-fault path
            // below once the budget is exhausted.
            if (deadlineTicks == long.MaxValue)
            {
                try { await head.ConfigureAwait(true); } catch { /* failures surfaced via TCSs */ }
                continue;
            }

            var nowTicks = Stopwatch.GetTimestamp();
            if (nowTicks >= deadlineTicks)
            {
                ForceFaultRemainingSlotsForDrainBudgetExpiry(budget);
                return;
            }
            var remainingMs = (long)((deadlineTicks - nowTicks) * 1000.0 / Stopwatch.Frequency);
            try
            {
                await head.WaitAsync(TimeSpan.FromMilliseconds(remainingMs)).ConfigureAwait(true);
            }
            catch (TimeoutException)
            {
                // Drain budget expired before this slot's FlushAsync
                // settled. Force-fault every remaining slot so callers
                // parked on AppendAsync / AppendBatchAsync are released
                // (rather than parking through the rest of host
                // shutdown) and the activation can finish tearing down.
                ForceFaultRemainingSlotsForDrainBudgetExpiry(budget);
                return;
            }
            catch
            {
                // Per-slot fault already surfaced via TCSs / _stickyFailure.
            }
        }
    }

    /// <summary>
    /// Force-faults every in-flight slot that has not yet unlinked,
    /// invoked by <see cref="DrainInFlightAsync"/> when the
    /// <see cref="LatticeOptions.WalDrainBudget"/> expires. Each slot's
    /// ack TCSs receive a typed <see cref="TimeoutException"/> so
    /// callers parked on <c>AppendAsync</c> / <c>AppendBatchAsync</c>
    /// are released; the slot is removed from <c>_inFlight</c> so the
    /// natural drain loop terminates. The underlying provider tasks
    /// are abandoned (the task references are still held by the slot's
    /// FlushAsync continuation but no caller awaits them after this
    /// point); they are harmlessly collected when the activation is
    /// finalised. The matching counter /
    /// histogram attribute the trip per <c>(tree, shard)</c>.
    /// </summary>
    private void ForceFaultRemainingSlotsForDrainBudgetExpiry(TimeSpan budget)
    {
        // Issue #6865: the drain's own TimeoutException is the inner of what callers see,
        // and the outcome decides the type. A slot still in flight with the provider may
        // land, so its acks get a WalStorageFault refusal (outcome unknown); the pending
        // batch and any append racing in on a later turn were never handed to the
        // provider, so they get the refused-before-work refusal, which also latches.
        var drainExpired = new TimeoutException(
            $"WAL deactivation drain for shard {_shardIndex} of tree '{_treeId}' "
            + $"exceeded the {budget} drain budget ({nameof(LatticeOptions.WalDrainBudget)}); "
            + "the in-flight chain was force-faulted so callers are released and the "
            + "activation can finish tearing down.");
        Exception ex = NotDispatchedRefusal(0, 0, drainExpired);
        LatticeSaturatedException? inFlightRefusal = null;

        List<InFlightFlush> abandoned;
        List<TaskCompletionSource<long>> stalePending;
        lock (_stateGate)
        {
            // Snapshot and clear the chain inside the gate so a
            // concurrent FlushAsync.finally (running on a continuation
            // that happens to race the budget expiry) cannot
            // double-remove a node. We hold the in-flight list as the
            // authoritative reference to the slot data; the slot's own
            // task may still settle later but its ack TCSs are about to
            // be faulted unconditionally and its node is no longer in
            // _inFlight, so the FlushAsync.finally's _inFlight.Remove
            // call becomes a no-op on the already-removed node.
            abandoned = new List<InFlightFlush>(_inFlight.Count);
            foreach (var slot in _inFlight)
            {
                abandoned.Add(slot);
                // The slot's FlushAsync - and so its provider call - is still
                // running, and its write may yet land. Record it so a move
                // quiesce cannot report a stable tail until it settles (#4525),
                // and so no read passes its window until then (#4621).
                if (slot.Task is { IsCompleted: false } flushTask)
                {
                    _outstandingProviderWork.Add(flushTask);
                    AbandonedWindows()?.Add(slot.StartOffset, slot.EndOffsetExclusive, flushTask);
                }
            }
            _inFlight.Clear();

            // The currently-accumulating pending batch's ack TCSs must
            // also be faulted: their offsets were assigned above a
            // window that is now logically orphaned, and no future
            // append will satisfy them. Recycle the rented lists so
            // the chain invariants are preserved if the activation is
            // somehow recovered (the standard pre-activation
            // initialise path does not re-enter the same activation,
            // but a fresh seed-list is cheaper than leaving the field
            // pointing at a half-consumed list).
            stalePending = _pendingAcks;
            for (var i = 0; i < _pendingSegments.Count; i++)
            {
                ReturnSegment(_pendingSegments[i]);
            }
            ReturnSegmentList(_pendingSegments);
            ReturnOffsetList(_pendingOffsets);
            _pendingSegments = RentSegmentList();
            _pendingOffsets = RentOffsetList();
            _pendingAcks = RentAckList();
            _pendingBatchSizeBytes = 0;

            // Latch a sticky failure so any append that races in on a
            // future grain turn fails fast rather than claiming offsets
            // we are about to fault.
            _stickyFailure ??= ex;
        }

        LatticeMetrics.WalShardDrainBudgetExpirations.Add(1, _treeTag, _shardTag, _tenantTag);
        LatticeMetrics.WalShardDrainBudgetForceFaultedSlots.Record(abandoned.Count, _treeTag, _shardTag, _tenantTag);
        Trace($"drain.budget.expired budget={budget} forceFaultedSlots={abandoned.Count}");

        // Every abandoned slot's FlushAsync is still running and may yet issue or finish
        // its provider call, so its outcome is unknown even when the call had not started.
        if (abandoned.Count > 0)
        {
            inFlightRefusal = StorageFaultRefusal(
                abandoned[0].StartOffset, abandoned[^1].EndOffsetExclusive, drainExpired);
        }

        foreach (var slot in abandoned)
        {
            var acks = slot.Acks;
            for (var i = 0; i < acks.Count; i++)
            {
                acks[i].TrySetException(inFlightRefusal!);
            }
        }
        for (var i = 0; i < stalePending.Count; i++)
        {
            stalePending[i].TrySetException(ex);
        }
    }

    /// <inheritdoc />
    public Task<long> AppendAsync(WalRecord entry, CancellationToken cancellationToken) =>
        AppendCoreAsync<long, UnstampedSingleShape>(entry, default, cancellationToken);

    /// <inheritdoc />
    public Task<WalStampedAppendResult> AppendStampedAsync(WalRecord entry, WalAppendStamp stamp, CancellationToken cancellationToken) =>
        AppendCoreAsync<WalStampedAppendResult, StampedSingleShape>(entry, stamp, cancellationToken);

    /// <summary>
    /// The single-entry append, unstamped or stamped (epic #5605). Specialised by
    /// <typeparamref name="TShape"/> so neither path pays a wrapper state machine:
    /// an unstamped append raises the partition's unstamped watermark, a stamped one
    /// is checked against the append fence in the locked step that assigns its
    /// offset and reports the watermark.
    /// </summary>
    private async Task<TResult> AppendCoreAsync<TResult, TShape>(
        WalRecord entry,
        WalAppendStamp stamp,
        CancellationToken cancellationToken,
        bool generationLoadTried = false)
        where TShape : struct, ISingleAppendShape<TResult>
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Write);
        EnsureInitialized();
        ThrowIfMoveFenced();
        var keyStamp = CallerKeyStamp();

        // Phase A horizontal-scaling diagnostic: stamp the wall-clock
        // entry timestamp so we can attribute caller-visible append
        // latency to (queue wait + cutover wait + provider duration).
        // The timestamp is cheap (Stopwatch.GetTimestamp) and recorded
        // unconditionally - the histogram is published on the shared
        // Lattice meter so it costs nothing when no listener subscribes.
        var appendStartTicks = Stopwatch.GetTimestamp();

        // If a previous flush in the chain failed, every subsequent
        // append fails fast with the same exception until the post-
        // failure resync re-aligns _nextOffset with the provider tail.
        // The resync runs inside DrainAndResyncAfterFailureAsync, which
        // is awaited by the failing flush before it returns; once it
        // completes _stickyFailure is cleared and new appends proceed.
        if (Volatile.Read(ref _stickyFailure) is { } sticky)
        {
            throw sticky;
        }

        // Encode the record once at append time. The exact encoded
        // byte count becomes the budget contribution (replacing the
        // historical heuristic) and the same bytes are handed to the
        // provider on flush via AppendEncodedBatchAsync - one encode per
        // append, no second pass inside the provider. The encoder
        // consumes the WalRecord directly: no producer-side
        // LatticeMutation round-trip on the append hot path.
        var writer = new PooledByteBufferWriter();
        try
        {
            encoder.Encode(in entry, writer);
        }
        catch
        {
            writer.Dispose();
            throw;
        }
        var segment = writer.DetachWrittenSegment();
        var size = segment.Count;
        var options = Options;
        var maxEntries = options.WalMaxBatchEntries;
        var maxBytes = options.WalMaxBatchBytes;
        var maxPending = options.WalMaxPendingBatches;

        // Cutover loop: flush the current pending batch when adding
        // `entry` would overflow the per-batch limits. The loop also
        // tolerates concurrent appends arriving across the await -
        // each iteration re-checks capacity against current pending
        // state.
        while (true)
        {
            bool needsCutover;
            bool atCap;
            Task? headTask = null;
            lock (_stateGate)
            {
                needsCutover = _pendingSegments.Count > 0
                    && (_pendingSegments.Count + 1 > maxEntries || _pendingBatchSizeBytes + size > maxBytes);
                if (!needsCutover)
                {
                    break;
                }
                atCap = _inFlight.Count >= maxPending;
                if (atCap)
                {
                    headTask = _inFlight.First!.Value.Task;
                }
            }
            if (atCap)
            {
                // At cap: apply back-pressure by awaiting the oldest
                // in-flight flush before starting another. This is the
                // only synchronisation point new appends see; under the
                // default cap of 1 it reproduces the original single-
                // in-flight protocol exactly.
                try { await headTask!.ConfigureAwait(true); } catch { /* surfaced via TCSs */ }
                if (Volatile.Read(ref _stickyFailure) is { } stickyMid)
                {
                    ReturnSegment(segment);
                    throw stickyMid;
                }
            }
            else
            {
                StartFlush();
            }
        }

        // Re-check sticky after any awaits in the cutover loop.
        if (Volatile.Read(ref _stickyFailure) is { } stickyPost)
        {
            ReturnSegment(segment);
            throw stickyPost;
        }

        TaskCompletionSource<long> tcs = null!;
        bool kickFlush = false;
        int queueDepth = 0;
        bool fenced = false;
        HybridLogicalClock refusedBelow = default;
        var fenceOutcome = WalAppendFenceOutcome.Admitted;
        var terminalMisuse = false;
        long unstampedWatermark;
        var leafForeign = -1L;
        lock (_stateGate)
        {
            // Re-check the move fence under the gate: a quiesce may have raised
            // it during the cutover-loop await above. Refusing here guarantees
            // no offset is assigned (and so no append commits to the source
            // provider) once the fence is up. The check and the offset
            // assignment are one atomic step under the gate - see
            // WalMoveFenceCore.IsAppendAdmitted.
            if (!WalMoveFenceCore.IsAppendAdmitted(_moveFenced))
            {
                fenced = true;
            }
            else if (!WalClockFloorCore.IsAdmitted(in entry, _floor, _localClusterId, keyStamp))
            {
                // Issue #4586: the floor check and the offset assignment are one
                // atomic step under the gate, exactly as a floor publication
                // pairs the floor with the next offset under it.
                refusedBelow = _floor;
            }
            else if (TShape.Stamped && (fenceOutcome = AdmitStampLocked(in stamp)) != WalAppendFenceOutcome.Admitted)
            {
                // Epic #5605: the stamp is checked in the same locked step that
                // would assign the offset, so a claim raised before this point
                // rejects it and one raised after it finds it below its head.
            }
            else
            {
                var offset = WalOffsetAllocationCore.Assign(ref _nextOffset);
                var zoneCursor = default(ReadZoneCursor);
                NoteReadZoneLocked(in entry, offset, ref zoneCursor, single: true);
                if (TShape.Stamped)
                {
                    leafForeign = NoteLeafAuthorLocked(in stamp, offset);
                }

                if (RaisesUnstampedWatermark(TShape.Stamped, in stamp, in entry))
                {
                    _unstampedWatermark = offset;
                    CountUnstampedSource(TShape.Stamped, in stamp, in entry);
                    NoteUnstampedKeyLocked(in entry, offset);
                    terminalMisuse = TShape.Stamped && stamp.IsCoordinatorTerminal;
                }
                _pendingSegments.Add(segment);
                _pendingOffsets.Add(offset);
                _pendingBatchSizeBytes += size;

                tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
                _pendingAcks.Add(tcs);

                // Decide whether to start a flush right now. Three triggers:
                //   1. _inFlight.Count < maxPending: there is spare capacity
                //      in the in-flight chain, so admitting this entry into
                //      its own flush keeps the latency floor flat while
                //      pipelining against any slots already in motion. The
                //      original protocol used `== 0` here, which made the
                //      pipelined cap unreachable under steady fan-in (every
                //      caller arriving while one flush was in motion parked
                //      on `acks[i].Task` and the chain depth never grew past
                //      one). With cap = 1 (the wire-compat default)
                //      `< maxPending` collapses back to `== 0`, so the
                //      single-in-flight protocol is unchanged.
                //   2. pending is full (reached WalMaxBatchEntries): kick a
                //      flush to fan out under multi-batch caps; otherwise the
                //      next entry's cutover would block on the head.
                //   3. pending is at the byte budget: same reasoning for the
                //      byte limit. Compared with the cutover loop's check,
                //      this is the "exact-fit" boundary - the next entry would
                //      definitely cut over.
                // Always honour the cap: never kick when at it. Once we
                // are under the cap the lone-entry latency floor (1) alone
                // is sufficient to admit this caller's flush; the pack
                // clauses (2) and (3) are subsumed by it. Keeping them out
                // of the predicate avoids re-evaluating the same boolean
                // twice on the hot path.
                kickFlush = _inFlight.Count < maxPending;
                queueDepth = _pendingSegments.Count;
            }

            unstampedWatermark = Math.Max(_unstampedWatermark, leafForeign);
        }
        if (fenced)
        {
            ReturnSegment(segment);
            throw new LatticeWalQuiescingException(
                $"WAL shard {_treeId}/{_shardIndex} is quiesced for a placement move; retry shortly.");
        }
        if (refusedBelow != HybridLogicalClock.Zero)
        {
            ReturnSegment(segment);
            throw RefuseBelowFloor(WalClockFloorCore.AskedStamp(in entry, keyStamp), refusedBelow, 1);
        }
        if (TShape.Stamped && fenceOutcome == WalAppendFenceOutcome.UnloadedGeneration && !generationLoadTried && !stamp.IsBulkSeed)
        {
            // #5831, F2: load the generation here (read-only, #5833 C1), then run the
            // whole admission again; never admit on the load.
            // A bulk seed is excluded (#5812 review C2): it fails closed and re-presents.
            ReturnSegment(segment);
            if (kickFlush)
            {
                StartFlush();
            }

            if (await LoadStampGenerationAsync(stamp, cancellationToken).ConfigureAwait(true) is { } accepted)
            {
                if (accepted)
                {
                    return await AppendCoreAsync<TResult, TShape>(entry, stamp, cancellationToken, generationLoadTried: true).ConfigureAwait(true);
                }

                fenceOutcome = WalAppendFenceOutcome.StaleGeneration;
            }

            RecordFenceRejection(fenceOutcome);
            return TShape.Rejected(fenceOutcome, unstampedWatermark);
        }

        if (fenceOutcome != WalAppendFenceOutcome.Admitted)
        {
            ReturnSegment(segment);
            RecordFenceRejection(fenceOutcome);
            return TShape.Rejected(fenceOutcome, unstampedWatermark);
        }
        if (terminalMisuse)
        {
            RecordTerminalClassMisuse(1);
        }
        LatticeMetrics.WalAppendQueueDepth.Record(
            queueDepth,
            new System.Diagnostics.TagList
            {
                _treeTag,
                _shardTag,
                _walPartitionsTag,
                _walMaxPendingBatchesTag,
                _tenantTag,
            });
        if (kickFlush)
        {
            StartFlush();
        }

        try
        {
            return TShape.Admitted(await tcs.Task.ConfigureAwait(true), unstampedWatermark);
        }
        finally
        {
            var elapsedMs = Stopwatch.GetElapsedTime(appendStartTicks).TotalMilliseconds;
            LatticeMetrics.WalAppendTurnWait.Record(
                elapsedMs,
                new System.Diagnostics.TagList
                {
                    _treeTag,
                    _shardTag,
                    _walPartitionsTag,
                    _walMaxPendingBatchesTag,
                    _tenantTag,
                });
        }
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<long>> AppendBatchAsync(IReadOnlyList<WalRecord> entries, CancellationToken cancellationToken) =>
        AppendBatchCoreAsync<IReadOnlyList<long>, UnstampedBatchShape>(entries, default, cancellationToken);

    /// <inheritdoc />
    public Task<WalStampedBatchResult> AppendBatchStampedAsync(
        IReadOnlyList<WalRecord> entries,
        WalAppendStamp stamp,
        CancellationToken cancellationToken) =>
        AppendBatchCoreAsync<WalStampedBatchResult, StampedBatchShape>(entries, stamp, cancellationToken);

    /// <inheritdoc />
    public async Task<WalMergedAppendOutcome[]> AppendMergedAsync(
        WalMergedAppendPart[] parts,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(parts);

        // Every part is started before any is awaited, in order, and each runs
        // synchronously up to its first wait exactly as a separately delivered
        // interleaved call would: the parts are appended as the same calls arriving
        // back to back, so nothing about the append itself changes.
        var unstamped = new Task<IReadOnlyList<long>>?[parts.Length];
        var stamped = new Task<WalStampedBatchResult>?[parts.Length];
        for (var i = 0; i < parts.Length; i++)
        {
            var part = parts[i];
            if (part.Stamp is { } stamp)
            {
                stamped[i] = AppendBatchStampedAsync(part.Entries, stamp, cancellationToken);
            }
            else
            {
                unstamped[i] = AppendBatchAsync(part.Entries, cancellationToken);
            }
        }

        var outcomes = new WalMergedAppendOutcome[parts.Length];
        for (var i = 0; i < parts.Length; i++)
        {
            try
            {
                outcomes[i] = stamped[i] is { } stampedTask
                    ? new WalMergedAppendOutcome(null, await stampedTask.ConfigureAwait(true), null)
                    : new WalMergedAppendOutcome(await unstamped[i]!.ConfigureAwait(true), null, null);
            }
            catch (Exception ex)
            {
                outcomes[i] = new WalMergedAppendOutcome(null, null, ex);
            }
        }

        return outcomes;
    }

    /// <summary>
    /// The batched append, unstamped or stamped (epic #5605), specialised by
    /// <typeparamref name="TShape"/> as <see cref="AppendCoreAsync{TResult, TShape}"/>
    /// is. A stamped batch checks the stamp for each entry in the locked step that
    /// assigns that entry's offset and stops at the first rejection, so the admitted
    /// entries are a prefix.
    /// </summary>
    private async Task<TResult> AppendBatchCoreAsync<TResult, TShape>(
        IReadOnlyList<WalRecord> entries,
        WalAppendStamp stamp,
        CancellationToken cancellationToken)
        where TShape : struct, IBatchAppendShape<TResult>
    {
        ArgumentNullException.ThrowIfNull(entries);
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Write);
        EnsureInitialized();
        ThrowIfMoveFenced();
        var keyStamp = CallerKeyStamp();

        if (entries.Count == 0)
        {
            return TShape.Empty();
        }

        // Defence-in-depth: reject a pathologically large batch before
        // pre-allocating the per-entry working arrays below, so a caller
        // cannot drive an unbounded up-front allocation (OOM) by passing a
        // huge entry count.
        if (entries.Count > MaxAppendBatchEntries)
        {
            throw new ArgumentOutOfRangeException(
                nameof(entries),
                entries.Count,
                $"A single AppendBatchAsync call accepts at most {MaxAppendBatchEntries} entries.");
        }

        // If a previous flush in the chain failed, every subsequent
        // append fails fast with the same exception until the post-
        // failure resync re-aligns _nextOffset with the provider tail.
        if (Volatile.Read(ref _stickyFailure) is { } sticky)
        {
            throw sticky;
        }

        // Encode every entry once at append time. The encoded bytes are
        // the same bytes the storage provider sees on flush via
        // AppendEncodedBatchAsync - one encode per entry, no second pass
        // inside the provider. We pre-allocate the segments and the
        // result-offsets array so the per-entry path inside the lock
        // is bound-checked but allocation-free. The encoder consumes
        // each WalRecord directly: no producer-side LatticeMutation
        // round-trip on the append hot path.
        var count = entries.Count;
        var segments = new ArraySegment<byte>[count];
        var sizes = new int[count];
        for (var i = 0; i < count; i++)
        {
            var record = entries[i];
            var writer = new PooledByteBufferWriter();
            try
            {
                encoder.Encode(in record, writer);
            }
            catch
            {
                writer.Dispose();
                // Return already-rented segments to the pool so an
                // encode failure mid-batch does not leak buffers.
                for (var j = 0; j < i; j++)
                {
                    ReturnSegment(segments[j]);
                }
                throw;
            }
            var segment = writer.DetachWrittenSegment();
            segments[i] = segment;
            sizes[i] = segment.Count;
        }

        var options = Options;
        var maxEntries = options.WalMaxBatchEntries;
        var maxBytes = options.WalMaxBatchBytes;
        var maxPending = options.WalMaxPendingBatches;
        var coalesceThreshold = options.WalAppendCoalescingInFlightThreshold;

        // Enqueue every entry. For each one, follow the same cutover
        // protocol AppendAsync uses (flush the current pending batch
        // when adding the next entry would overflow the per-batch
        // limits, applying back-pressure when at the in-flight cap).
        // We hold no segments outside the loop; the segments[] array
        // and the parked TCSs together form the per-entry pending
        // state. The loop releases the gate around each await; offset
        // assignment is serialised under _stateGate so the assigned
        // offsets remain dense and ascending across the whole batch.
        var offsets = new long[count];
        var acks = new TaskCompletionSource<long>[count];
        var admittedAgainst = new HybridLogicalClock { WallClockTicks = -1 };
        var admittedCount = count;
        var fenceOutcome = WalAppendFenceOutcome.Admitted;
        long unstampedWatermark = -1;
        var leafForeign = -1L;
        // Epic #5605: a multi-entry stamped batch holds its leaf's claims and
        // retirement back until every entry has been assigned, so no claim raise
        // can fall between two of its entries and leave a partially admitted batch.
        var batchRegistered = false;
        var terminalMisuses = 0;
        var generationLoadTried = false;

        // #6166: whether the batch's previous entry was tabled, so a sorted batch extends one
        // slot once the table is full.
        var unstampedRun = false;

        // #6166: the read zone this batch's entries extend, however other batches interleave.
        var zoneCursor = default(ReadZoneCursor);

        // #6166: a bulk seed's time in this shard, enqueue (cap waits included) then ack.
        var seedStarted = TShape.Stamped && stamp.IsBulkSeed && AwaitDiagnostics.Enabled
            ? System.Diagnostics.Stopwatch.GetTimestamp()
            : 0L;
        try
        {
            for (var i = 0; i < count; i++)
            {
                var size = sizes[i];

                while (true)
                {
                    bool needsCutover;
                    bool atCap;
                    Task? headTask = null;
                    lock (_stateGate)
                    {
                        needsCutover = _pendingSegments.Count > 0
                            && (_pendingSegments.Count + 1 > maxEntries || _pendingBatchSizeBytes + size > maxBytes);
                        if (!needsCutover)
                        {
                            break;
                        }
                        atCap = _inFlight.Count >= maxPending;
                        if (atCap)
                        {
                            headTask = _inFlight.First!.Value.Task;
                        }
                    }
                    if (atCap)
                    {
                        if (seedStarted != 0L)
                        {
                            AwaitDiagnostics.Count("wal.shard.seed.cap-wait");
                        }

                        try { await headTask!.ConfigureAwait(true); } catch { /* surfaced via TCSs */ }
                        if (Volatile.Read(ref _stickyFailure) is { } stickyMid)
                        {
                            // Failed mid-batch: return un-enqueued segments
                            // and surface the sticky failure. Segments at
                            // indexes < i are already owned by either the
                            // failed in-flight flush (returned by failure
                            // handling) or by the still-pending batch which
                            // will fault its own TCSs.
                            for (var j = i; j < count; j++)
                            {
                                ReturnSegment(segments[j]);
                            }
                            throw stickyMid;
                        }
                    }
                    else
                    {
                        StartFlush();
                    }
                }

                if (Volatile.Read(ref _stickyFailure) is { } stickyPost)
                {
                    for (var j = i; j < count; j++)
                    {
                        ReturnSegment(segments[j]);
                    }
                    throw stickyPost;
                }

                bool kickFlush = false;
                bool fenced = false;
                HybridLogicalClock refusedBelow = default;
                lock (_stateGate)
                {
                    // Re-check the move fence under the gate (a quiesce may have
                    // raised it during a cutover await earlier in this batch loop).
                    if (!WalMoveFenceCore.IsAppendAdmitted(_moveFenced))
                    {
                        fenced = true;
                    }
                    else if (_floor != admittedAgainst && !IsBatchRemainderAdmitted(entries, i, keyStamp))
                    {
                        // Issue #4586: the remainder of the batch is checked against
                        // the floor in force when its next offset is assigned, and
                        // again whenever a floor published during a cutover await
                        // has moved it, so a mid-batch publication still binds every
                        // later offset. Checking the whole remainder at once means a
                        // refusal before the first entry splits nothing.
                        refusedBelow = _floor;
                    }
                    else if (TShape.Stamped && (fenceOutcome = AdmitStampLocked(in stamp)) != WalAppendFenceOutcome.Admitted)
                    {
                        // Epic #5605: checked per entry in the step that would assign
                        // its offset; the first rejection ends the batch below.
                    }
                    else
                    {
                        admittedAgainst = _floor;
                        var offset = WalOffsetAllocationCore.Assign(ref _nextOffset);
                        NoteReadZoneLocked(entries[i], offset, ref zoneCursor, single: count == 1);
                        if (TShape.Stamped)
                        {
                            leafForeign = NoteLeafAuthorLocked(in stamp, offset);
                        }

                        if (RaisesUnstampedWatermark(TShape.Stamped, in stamp, entries[i]))
                        {
                            _unstampedWatermark = offset;
                            CountUnstampedSource(TShape.Stamped, in stamp, entries[i]);
                            unstampedRun = NoteUnstampedKeyLocked(entries[i], offset, unstampedRun);
                            if (TShape.Stamped && stamp.IsCoordinatorTerminal)
                            {
                                terminalMisuses++;
                            }
                        }
                        else if (i == 0 && count > 1 && !stamp.IsCoordinatorTerminal)
                        {
                            // A terminal-class batch has no leaf entry to hold back.
                            RegisterStampedBatchLocked(in stamp);
                            batchRegistered = true;
                        }
                        offsets[i] = offset;
                        _pendingSegments.Add(segments[i]);
                        _pendingOffsets.Add(offset);
                        _pendingBatchSizeBytes += size;

                        var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
                        acks[i] = tcs;
                        _pendingAcks.Add(tcs);

                        // Only kick a flush mid-batch when the per-batch caps
                        // are saturated; deferring the latency-floor trigger to
                        // the final entry of the batch is what gives the batched
                        // path its win - the whole batch shares a single flush
                        // window when it fits under the caps.
                        // The final-entry branch reproduces the AppendAsync
                        // protocol's latency-floor guarantee (a lone entry must
                        // not wait for a future cutover) once the entire batch
                        // has been enqueued, and now also opens a new flush when
                        // the chain has spare capacity below WalMaxPendingBatches
                        // so the cap is actually reachable under steady fan-in.
                        // With cap = 1 the outer `_inFlight.Count < maxPending`
                        // guard collapses to `_inFlight.Count == 0`, so the
                        // single-in-flight protocol is preserved bit-for-bit.
                        //
                        // #3396: the final-entry kick is suppressed once
                        // `coalesceThreshold` flushes are already in flight, so
                        // that a shard being fed tiny fan-out slices accumulates
                        // them into one larger append instead of paying a provider
                        // round trip per slice. Below the threshold it is held back
                        // for a small share of a storage call after the last flush
                        // started (OpensPartialFlushLocked), never on a shard with
                        // nothing in flight. Neither can strand the pending batch:
                        // both require a flush in flight, and its completion path
                        // kicks a follow-on flush whenever a pending batch is
                        // waiting under the cap.
                        var isLast = i == count - 1;
                        kickFlush = _inFlight.Count < maxPending
                            && (_pendingSegments.Count >= maxEntries
                                || _pendingBatchSizeBytes >= maxBytes
                                || (isLast && OpensPartialFlushLocked(coalesceThreshold)));
                    }

                    if (fenceOutcome != WalAppendFenceOutcome.Admitted)
                    {
                        // The admitted prefix may sit in the pending batch with no
                        // flush kicked, because the latency-floor kick is reserved for
                        // the batch's last entry. Kick it now when the chain has room;
                        // otherwise the head's completion kicks the follow-on.
                        kickFlush = _pendingSegments.Count > 0 && _inFlight.Count < maxPending;
                    }

                    unstampedWatermark = Math.Max(_unstampedWatermark, leafForeign);
                }
                if (TShape.Stamped && i == 0 && fenceOutcome == WalAppendFenceOutcome.UnloadedGeneration && !generationLoadTried && !stamp.IsBulkSeed)
                {
                    // #5831, F2: nothing of this batch is allocated or registered yet. Load
                    // the generation (read-only, #5833 C1), then run the first entry's
                    // admission again; never admit on the load's result.
                    // A bulk seed is excluded (#5812 review C2): it fails closed and re-presents.
                    generationLoadTried = true;
                    if (kickFlush)
                    {
                        StartFlush();
                    }

                    if (await LoadStampGenerationAsync(stamp, cancellationToken).ConfigureAwait(true) is { } accepted)
                    {
                        if (accepted)
                        {
                            fenceOutcome = WalAppendFenceOutcome.Admitted;
                            i--;
                            continue;
                        }

                        fenceOutcome = WalAppendFenceOutcome.StaleGeneration;
                    }

                    kickFlush = false;
                }

                if (fenceOutcome != WalAppendFenceOutcome.Admitted)
                {
                    for (var j = i; j < count; j++)
                    {
                        ReturnSegment(segments[j]);
                        offsets[j] = WalStampedBatchResult.Rejected;
                    }

                    admittedCount = i;
                    if (kickFlush)
                    {
                        StartFlush();
                    }

                    RecordFenceRejection(fenceOutcome);
                    break;
                }
                if (fenced)
                {
                    // Refused mid-batch: return every not-yet-enqueued segment and
                    // surface the transient quiesce signal. Entries already enqueued
                    // at indexes < i are owned by the pending/in-flight batches and
                    // settle (or fault) on their own TCSs.
                    for (var j = i; j < count; j++)
                    {
                        ReturnSegment(segments[j]);
                    }
                    throw new LatticeWalQuiescingException(
                        $"WAL shard {_treeId}/{_shardIndex} is quiesced for a placement move; retry shortly.");
                }
                if (refusedBelow != HybridLogicalClock.Zero)
                {
                    // Refused below the clock floor: as for the fence, entries
                    // already enqueued at indexes < i settle on their own TCSs. That
                    // only happens when a floor was published during this batch's
                    // cutover await and a later entry is older than the floor lag.
                    for (var j = i; j < count; j++)
                    {
                        ReturnSegment(segments[j]);
                    }
                    throw RefuseBelowFloor(FirstRefusedStamp(entries, i, keyStamp), refusedBelow, count - i);
                }
                if (kickFlush)
                {
                    StartFlush();
                }
            }
        }
        finally
        {
            if (batchRegistered)
            {
                ReleaseStampedBatch(in stamp);
            }

            if (terminalMisuses > 0)
            {
                RecordTerminalClassMisuse(terminalMisuses);
            }
        }

        var acksStarted = seedStarted != 0L ? System.Diagnostics.Stopwatch.GetTimestamp() : 0L;

        // Await every per-entry ack. The first one's completion is the
        // batch's commit point in the common case (every entry shares
        // one flush window); when the batch was cut over mid-stream
        // the later entries belong to later flushes and we observe
        // their independent completions here.
        for (var i = 0; i < admittedCount; i++)
        {
            await acks[i].Task.ConfigureAwait(true);
        }

        if (acksStarted != 0L)
        {
            AwaitDiagnostics.Count("wal.shard.seed.batch");
            AwaitDiagnostics.Add("wal.shard.seed.enqueue.us", (long)System.Diagnostics.Stopwatch.GetElapsedTime(seedStarted, acksStarted).TotalMicroseconds);
            AwaitDiagnostics.Add("wal.shard.seed.ack.us", (long)System.Diagnostics.Stopwatch.GetElapsedTime(acksStarted).TotalMicroseconds);
            int inFlight;
            lock (_stateGate)
            {
                inFlight = _inFlight.Count;
            }

            AwaitDiagnostics.Add("wal.shard.seed.in-flight", inFlight);
        }

        return TShape.Complete(offsets, admittedCount, unstampedWatermark, fenceOutcome);
    }

    /// <summary>
    /// The exclusive upper bound of the durable, gap-free offset prefix:
    /// the lowest offset that is <b>not yet guaranteed</b> to be durably
    /// persisted and contiguous with everything below it. Every offset
    /// strictly below this watermark is durable and forms an unbroken run
    /// from the log head; every offset at or above it may be missing from
    /// the provider even though a <em>higher</em> offset is already present.
    /// <para>
    /// The watermark is <see cref="_nextOffset"/> when no flush is in
    /// flight (all assigned offsets have either persisted contiguously or
    /// been resynced away by a flush failure), and the start offset of the
    /// oldest in-flight flush otherwise. Offsets are assigned under
    /// <see cref="_stateGate"/> in strictly increasing order and each
    /// in-flight flush owns a contiguous, non-overlapping window
    /// (<see cref="_inFlight"/> is ordered oldest-first), so the first
    /// in-flight window's start offset is precisely the first
    /// not-yet-durable offset. Pending (un-flushed) entries always carry
    /// higher offsets than any in-flight window, and are absent from the
    /// provider, so they cannot introduce a hole below this bound.
    /// </para>
    /// <para>
    /// Read seams must never surface an entry at or above this watermark to
    /// a cursor-advancing consumer: because concurrent flushes persist
    /// their windows to the provider independently and out of completion
    /// order, a higher window can land before the oldest in-flight window,
    /// leaving a transient prefix hole. A shipper/materialiser that read
    /// past that hole would advance its durable cursor beyond the hole and
    /// strand the still-in-flight entries forever once they finally land
    /// below the advanced cursor - a silent, permanent replication /
    /// projection gap. Clamping every read at this watermark defers those
    /// higher offsets by exactly one poll tick (until the hole fills),
    /// which is the same at-least-once catch-up the steady state already
    /// relies on.
    /// </para>
    /// </summary>
    private long DurableContiguousTailOffset()
    {
        lock (_stateGate)
        {
            var tail = WalShippingWatermark.DurableContiguousTail(
                _inFlight.Count != 0,
                _inFlight.First?.Value.StartOffset ?? 0L,
                _nextOffset);

            // Never past the highest stored offset + 1: a recovering allocator can
            // issue anything above it again, so a trailing hole stays unexposed
            // until something lands above it (issue #4621).
            // The read clamp the post-failure resync relies on (issue #5825): see the
        // ordering note in the failure handler.
        if (_highestStored + 1 < tail)
            {
                tail = _highestStored + 1;
            }

            // An abandoned flush whose provider call has not settled may still land
            // below every offset allocated after it, so nothing at or above its
            // window is exposed until it settles (issue #4621).
            return AbandonedWindows()?.LowestUnsettledStart() is { } abandoned && abandoned < tail
                ? abandoned
                : tail;
        }
    }

    /// <summary>
    /// The offset an allocator re-seeded from the provider's tail hands out next:
    /// one past <paramref name="highest"/>, and never below the end of a window
    /// whose provider call this shard abandoned while it is still in motion
    /// (issue #5799). Such a call can still land its whole window, possibly above a
    /// gap the failed window left, so an offset reissued beneath its end collides
    /// with the landing: the provider refuses one of the two, and the shard latches
    /// that refusal as its sticky failure. Skipping the window leaves at worst a
    /// hole if the call never lands, which readers pass once it settles (issue
    /// #4621). The record is process-wide, so a predecessor activation's calls on
    /// this silo count as well: each registers before its activation finishes
    /// deactivating, so before a successor on this silo can recover. Used by
    /// activation recovery and the post-failure resync alike.
    /// <para>
    /// <paramref name="abandonedEndBeforeRead"/> is <see cref="UnsettledAbandonedEnd"/>
    /// taken before the provider's tail was read. A window that lands and settles
    /// between that read and this call is in neither the tail nor the record any
    /// more, so only the earlier snapshot keeps the allocator from going back
    /// beneath it.
    /// </para>
    /// </summary>
    private long RecoveredNextOffsetPastAbandoned(long highest, long? abandonedEndBeforeRead)
    {
        var next = WalOffsetAllocationCore.RecoveredNextOffset(highest);
        if (abandonedEndBeforeRead is { } before && before > next)
        {
            next = before;
        }

        return UnsettledAbandonedEnd() is { } now && now > next ? now : next;
    }

    /// <summary>
    /// One past the highest offset of an in-flight flush slot that no failure
    /// handler has faulted, or <see langword="null"/> when there is none. Such a
    /// slot is a predecessor of a failed window whose provider call is still in
    /// motion and will commit durably, so the post-failure resync must not
    /// reissue its offsets (issue #6342). Caller holds <see cref="_stateGate"/>.
    /// </summary>
    private long? InFlightPredecessorEndLocked()
    {
        long? end = null;
        for (var n = _inFlight.First; n is not null; n = n.Next)
        {
            if (!n.Value.FaultedByFailure && (end is null || n.Value.EndOffsetExclusive > end))
            {
                end = n.Value.EndOffsetExclusive;
            }
        }

        return end;
    }

    /// <summary>
    /// One past the highest offset of a window this shard abandoned whose provider
    /// call is still in motion, or <see langword="null"/> when there is none.
    /// </summary>
    private long? UnsettledAbandonedEnd()
    {
        lock (_stateGate)
        {
            return AbandonedWindows()?.HighestUnsettledEndExclusive();
        }
    }

    /// <summary>
    /// This shard's record in <see cref="WalAbandonedFlushRegistry"/>, resolved for
    /// the current provider; <see langword="null"/> before initialisation. Read and
    /// cached under <see cref="_stateGate"/>.
    /// </summary>
    private WalAbandonedFlushRegistry.ShardWindows? AbandonedWindows()
    {
        if (_provider is null || string.IsNullOrEmpty(_treeId))
        {
            return null;
        }

        if (!ReferenceEquals(_abandonedWindowsProvider, _provider))
        {
            _abandonedWindows = WalAbandonedFlushRegistry.For(_provider, _treeId, _shardIndex);
            _abandonedWindowsProvider = _provider;
        }

        return _abandonedWindows;
    }

    /// <summary>
    /// Records a flush window whose provider call the activation stopped waiting
    /// for while it may still land: for the move quiesce (issue #4525) and for the
    /// read watermark (issue #4621). The window stays fenced until nothing of it
    /// can still land, which is later than the call's completion when the call
    /// faults with an unknown outcome (issue #6146).
    /// </summary>
    private void TrackAbandonedWindow(long startOffset, long endOffsetExclusive, Task? work)
    {
        if (work is null)
        {
            return;
        }

        var fence = UntilNothingCanLand(work);
        if (fence is null)
        {
            return;
        }

        lock (_stateGate)
        {
            _outstandingProviderWork.Add(fence);
            AbandonedWindows()?.Add(startOffset, endOffsetExclusive, fence);
        }
    }

    /// <summary>
    /// Returns a task that completes, never faulting, once nothing of
    /// <paramref name="work"/> can still land, or <see langword="null"/> when that
    /// is already so (issue #6146). A flush whose deadline abandons its provider
    /// call cancels the call too, and the provider may surface the cancellation
    /// promptly, marked unknown, while the abandoned request can still commit; the
    /// call's completion alone would retire the window and let the resync reissue
    /// offsets beneath a landing still in motion. Work that has already completed
    /// is resolved synchronously, without allocating.
    /// </summary>
    private static Task? UntilNothingCanLand(Task work)
    {
        if (!work.IsCompleted)
        {
            return UntilNothingCanLandAsync(work);
        }

        return UnsettledOutcomeOf(work) is { IsCompleted: false } settled ? settled : null;
    }

    private static async Task UntilNothingCanLandAsync(Task work)
    {
        await work.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext);
        if (UnsettledOutcomeOf(work) is { } settled)
        {
            await settled.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext);
        }
    }

    /// <summary>
    /// The settle signal of the unknown outcome a completed <paramref name="work"/>
    /// faulted with, or <see langword="null"/> when it succeeded or faulted with a
    /// fault the provider did not mark, which proves nothing of the batch can land.
    /// </summary>
    private static Task? UnsettledOutcomeOf(Task work)
    {
        if (work.IsCompletedSuccessfully)
        {
            return null;
        }

        if (work.Exception is { } faulted)
        {
            return WalAppendOutcomeUnknown.Find(faulted)?.Settled;
        }

        // A cancelled task exposes the cancellation the provider surfaced, and so
        // its mark, only by rethrowing it.
        try
        {
            work.GetAwaiter().GetResult();
            return null;
        }
        catch (Exception cancelled)
        {
            return WalAppendOutcomeUnknown.Find(cancelled)?.Settled;
        }
    }

    /// <inheritdoc />
    public async ValueTask<WalShardPage> ReadAsync(long fromSequence, int maxEntries, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.RangeRead);

        if (fromSequence < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(fromSequence),
                fromSequence,
                "Sequence numbers start at 0; negative values are not valid.");
        }

        if (maxEntries < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxEntries),
                maxEntries,
                "At least one entry must be requested per page.");
        }

        EnsureInitialized();

        // Idle fast-path: a commit-log read at or beyond the durable,
        // gap-free prefix returns nothing without a storage round-trip.
        // The bound is DurableContiguousTailOffset() rather than the raw
        // _nextOffset tail: a read must never surface an offset that sits
        // above a still-in-flight lower offset, because concurrent flushes
        // persist out of completion order and can leave a transient prefix
        // hole (see DurableContiguousTailOffset). On a caught-up source
        // the empty page (a value type, with a cached-singleton Entries
        // array, so no heap allocation) matches the provider path's empty
        // result below, so those callers observe no behavioural change.
        var durableTail = DurableContiguousTailOffset();
        if (fromSequence >= durableTail)
        {
            return new WalShardPage
            {
                Entries = Array.Empty<WalShardSequencedEntry>(),
                NextSequence = fromSequence,
            };
        }

        if (TryReadFromCache(fromSequence, maxEntries, durableTail, out var cachedPage))
        {
            return cachedPage;
        }

        var collected = new List<WalShardSequencedEntry>(Math.Min(maxEntries, 64));
        var fromOffsetExclusive = fromSequence - 1;
        await foreach (var walEntry in _provider
            .ReadAsync(_treeId, _shardIndex, fromOffsetExclusive, maxEntries, cancellationToken)
            .ConfigureAwait(true))
        {
            // Stop at the durable-contiguous watermark: any offset at or
            // above it may sit above a transient prefix hole (a lower
            // offset still in flight), so surfacing it would let a
            // cursor-advancing reader strand the in-flight entries. The
            // provider returns offsets ascending, so the first at-or-above
            // entry ends the page; the deferred tail is picked up on the
            // next poll once the hole fills.
            if (!WalShippingWatermark.IsOffsetExposable(walEntry.Offset, durableTail))
            {
                break;
            }

            collected.Add(ToSequencedEntry(in walEntry));
            if (collected.Count >= maxEntries)
            {
                break;
            }
        }

        var nextSequence = collected.Count == 0 ? fromSequence : collected[^1].Sequence + 1;
        return new WalShardPage
        {
            Entries = collected,
            NextSequence = nextSequence,
        };
    }

    /// <inheritdoc />
    public async ValueTask<WalShardPage> ReadFilteredAsync(
        long fromSequence,
        long toSequenceInclusive,
        int maxEntries,
        WalKeyFilter filter,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.RangeRead);

        if (fromSequence < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(fromSequence),
                fromSequence,
                "Sequence numbers start at 0; negative values are not valid.");
        }

        if (maxEntries < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxEntries),
                maxEntries,
                "At least one entry must be requested per page.");
        }

        EnsureInitialized();

        // The durable-contiguous clamp is applied to the window the provider
        // EXAMINES, not only to what it returns as ReadAsync does. This read
        // drops excluded entries, so a page reports how far it scanned only
        // through its LAST entry. Were the provider allowed to examine past the
        // watermark, whatever it dropped there would be invisible to
        // NextSequence, and a page that kept nothing below the watermark would
        // read as the end of the log. Bounding the window keeps the last entry
        // examined exposable, which is what lets the trailing routing-only
        // entry surface on this page.
        var durableTail = DurableContiguousTailOffset();
        var upperInclusive = Math.Min(toSequenceInclusive, durableTail - 1);
        return fromSequence > upperInclusive
            ? WalShardPage.Empty(fromSequence)
            : await ReadFilteredWindowAsync(fromSequence, upperInclusive, maxEntries, filter, cancellationToken);
    }

    /// <summary>
    /// The filtered read of <c>[<paramref name="fromSequence"/>, <paramref name="upperInclusive"/>]</c>,
    /// a window the caller has bounded to settled offsets.
    /// </summary>
    private async ValueTask<WalShardPage> ReadFilteredWindowAsync(
        long fromSequence,
        long upperInclusive,
        int maxEntries,
        WalKeyFilter filter,
        CancellationToken cancellationToken)
    {
        if (TryReadFilteredFromCache(fromSequence, upperInclusive, maxEntries, filter, out var cachedPage))
        {
            return cachedPage;
        }

        // Pooled rather than a List sized to the window: on a partition shared
        // by many leaves a page keeps little of what it examined, so only the
        // exact-length result below is allocated.
        var buffer = ArrayPool<WalShardSequencedEntry>.Shared.Rent(Math.Min(maxEntries, 64));
        var count = 0;
        try
        {
            // The rule is re-applied over the provider's output rather than
            // trusted. It is idempotent over a conforming provider, and it is
            // what guarantees no excluded payload crosses this grain boundary
            // from one that is not - a third-party override that ignores the
            // filter, say.
            var delivered = 0;
            var trailingExcluded = false;
            var trailing = default(WalEntry);
            await foreach (var walEntry in _provider
                .ReadFilteredAsync(
                    _treeId, _shardIndex, fromSequence - 1, upperInclusive, maxEntries, filter, cancellationToken)
                .ConfigureAwait(true))
            {
                if (walEntry.Offset > upperInclusive)
                {
                    break;
                }

                delivered++;
                if (filter.Excludes(walEntry.Mutation.Kind, walEntry.Mutation.Key))
                {
                    trailingExcluded = true;
                    trailing = walEntry;
                }
                else
                {
                    trailingExcluded = false;
                    Append(ref buffer, ref count, ToSequencedEntry(in walEntry));
                }

                if (delivered >= maxEntries)
                {
                    break;
                }
            }

            // The trailing routing-only entry carries nothing a reader applies,
            // so it skips the mode and origin resolution a real record needs.
            if (trailingExcluded)
            {
                Append(ref buffer, ref count, new WalShardSequencedEntry
                {
                    Sequence = trailing.Offset,
                    Entry = new WalRecord
                    {
                        TreeId = trailing.Mutation.TreeId ?? string.Empty,
                        Op = trailing.Mutation.Kind,
                        Key = trailing.Mutation.Key,
                    },
                });
            }

            if (count == 0)
            {
                return WalShardPage.Empty(fromSequence);
            }

            var entries = buffer.AsSpan(0, count).ToArray();
            return new WalShardPage
            {
                Entries = entries,
                NextSequence = entries[^1].Sequence + 1,
            };
        }
        finally
        {
            // Entries hold references (tree id, key strings), so the slots this
            // page filled are cleared before the buffer goes back. Only those:
            // clearArray: true memsets the whole rental, which the power-of-two
            // growth in Append can leave at nearly twice the entries written,
            // and the shipper polls this read path continuously.
            buffer.AsSpan(0, count).Clear();
            ArrayPool<WalShardSequencedEntry>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// Appends to a pooled buffer, growing it from the pool when full.
    /// </summary>
    private static void Append(ref WalShardSequencedEntry[] buffer, ref int count, in WalShardSequencedEntry entry)
    {
        if (count == buffer.Length)
        {
            var larger = ArrayPool<WalShardSequencedEntry>.Shared.Rent(buffer.Length * 2);
            buffer.AsSpan(0, count).CopyTo(larger);
            // Every slot of the old buffer is populated here (count == Length),
            // so the prefix clear covers it exactly while skipping the pool's
            // round-up slack that clearArray: true would also memset.
            buffer.AsSpan(0, count).Clear();
            ArrayPool<WalShardSequencedEntry>.Shared.Return(buffer);
            buffer = larger;
        }

        buffer[count++] = entry;
    }
    /// <summary>
    /// Translates a provider-boundary entry into the sequenced
    /// <see cref="WalRecord"/> a read page carries, recovering the declared
    /// merge mode and the origin cluster id. Shared by every entry-shaped read
    /// so the two cannot drift apart.
    /// </summary>
    private WalShardSequencedEntry ToSequencedEntry(in WalEntry walEntry)
    {
        // Recover the declared merge mode durably. Since wire id 26
        // the encoded WAL record persists the authored mode, so a
        // record decoded by the storage provider carries it on
        // walEntry.Mutation.Mode - the authoritative source for the
        // replay/fold. Only when the durable mode is the enum default
        // (a plain LWW write, or a legacy record authored before the
        // slot was tagged) do we consult the resolver, preserving the
        // historical behaviour and the cross-cluster ship typing.
        // This stops a non-replicated CRDT tree's delta-only record
        // from replaying as an LWW null (issue #926): the resolver
        // returns null -> LwwRegister for any tree it does not know,
        // which previously clobbered the durable mode here. The resolver is
        // consulted under the logical tree (issue #5306), as the leaf and the
        // writer's stamp are, so a derived physical copy reads its tree's mode.
        var mode = walEntry.Mutation.Mode != LatticeMergeMode.LwwRegister
            ? walEntry.Mutation.Mode
            : modeResolver.Resolve(optionsResolver.GetMetricTreeId(walEntry.Mutation.TreeId)) ?? LatticeMergeMode.LwwRegister;
        // The WAL is durability-only at the core layer; the origin
        // cluster id is stamped upstream on the mutation itself by
        // the replication observer (when the replication package is
        // registered). Single-cluster hosts have no cluster id, so
        // the converter receives an empty string and the resulting
        // record's OriginClusterId is empty too.
        // The mutation's own OriginClusterId wins when present (a
        // remote-replay path stamped it before reaching the WAL).
        // When it is null - i.e. a foreground commit on a host
        // where the replication observer has not yet stamped - the
        // resolver supplies the local cluster id. Single-cluster
        // hosts get string.Empty from the default resolver and the
        // resulting record's OriginClusterId is empty. The resolver is
        // consulted under the logical tree (issue #5313), as the writer's
        // stamp is, so a derived copy reads its tree's configured identity.
        var entry = WalRecordConverter.ToWalRecord(
            walEntry.Mutation,
            mode,
            originClusterId: clusterIdResolver.Resolve(optionsResolver.GetMetricTreeId(walEntry.Mutation.TreeId)));
        return new WalShardSequencedEntry { Sequence = walEntry.Offset, Entry = entry };
    }

    /// <inheritdoc />
    public async ValueTask<WalShardShippingPage> ReadShippingAsync(long fromSequence, int maxEntries, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.RangeRead);

        if (fromSequence < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(fromSequence),
                fromSequence,
                "Sequence numbers start at 0; negative values are not valid.");
        }

        if (maxEntries < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxEntries),
                maxEntries,
                "At least one entry must be requested per page.");
        }

        EnsureInitialized();

        // Issue #4586: pair the partition's clock floor with the next offset
        // before reading, advancing the floor first when the capability gate is
        // open and it has fallen half a lag behind. Synchronous unless the floor
        // is being advanced, so the idle fast path below stays allocation-free.
        var publication = await PublishClockFloorAsync(cancellationToken).ConfigureAwait(true);

        // Idle fast-path: a shipper read at or beyond the durable, gap-free
        // prefix returns nothing without a storage round-trip. The bound is
        // DurableContiguousTailOffset() rather than the raw _nextOffset
        // tail: surfacing an offset that sits above a still-in-flight lower
        // offset would let the shipper advance its per-partition cursor past
        // the transient prefix hole and strand the in-flight entries forever
        // (see DurableContiguousTailOffset). The empty page is
        // allocation-free - WalShardShippingPage is a value type and
        // Array.Empty is a cached singleton - and is identical to the empty
        // result the provider path produces below, so the shipper's
        // merge/cursor logic is unaffected.
        var durableTail = DurableContiguousTailOffset();
        if (fromSequence >= durableTail)
        {
            return new WalShardShippingPage
            {
                Entries = Array.Empty<WalShardShippingEntry>(),
                NextSequence = fromSequence,
                ClockFloor = publication.Floor,
                ClockFloorOffset = publication.Offset,
            };
        }

        if (TryReadShippingFromCache(fromSequence, maxEntries, durableTail, out var cachedEntries))
        {
            return new WalShardShippingPage
            {
                Entries = cachedEntries,
                NextSequence = cachedEntries[^1].Sequence + 1,
                ClockFloor = publication.Floor,
                ClockFloorOffset = publication.Offset,
            };
        }

        // Drain the bytes-shaped read seam so providers that natively
        // store encoded payloads (Azure Table Storage) hand the rows
        // through verbatim. Third-party providers fall back to the
        // default body on IWalStorageProvider, which decodes via
        // ReadAsync and re-encodes via the same encoder; the receiver
        // observes byte-for-byte identical payloads either way.
        var fromOffsetExclusive = fromSequence - 1;
        var page = await _provider
            .ReadEncodedAsync(_treeId, _shardIndex, fromOffsetExclusive, maxEntries, encoder, cancellationToken)
            .ConfigureAwait(true);

        var segments = page.EncodedEntries.Span;
        var offsets = page.Offsets.Span;
        var collected = new List<WalShardShippingEntry>(segments.Length);
        for (var i = 0; i < segments.Length; i++)
        {
            // Stop at the durable-contiguous watermark: any offset at or
            // above it may sit above a transient prefix hole (a lower
            // offset still in flight), so shipping it would advance the
            // partition cursor past the unshipped hole. The provider
            // returns offsets ascending, so the first at-or-above offset
            // ends the page; the deferred tail ships on the next pump tick
            // once the hole fills.
            if (!WalShippingWatermark.IsOffsetExposable(offsets[i], durableTail))
            {
                break;
            }

            // The shipping page is dispatched across grain boundaries,
            // so the encoded payload must be a self-contained byte[]
            // (provider-owned segments are scoped to the provider call
            // only). The copy is unavoidable here; it is paid once per
            // entry per ship, not per peer.
            var seg = segments[i];
            var copy = seg.Count == 0 ? Array.Empty<byte>() : seg.AsSpan().ToArray();
            collected.Add(new WalShardShippingEntry { Sequence = offsets[i], EncodedPayload = copy });
        }

        var nextShippingSequence = collected.Count == 0 ? fromSequence : collected[^1].Sequence + 1;
        return new WalShardShippingPage
        {
            Entries = collected,
            NextSequence = nextShippingSequence,
            ClockFloor = publication.Floor,
            ClockFloorOffset = publication.Offset,
        };
    }

    /// <inheritdoc />
    public ValueTask<long> GetNextSequenceAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();
        return ValueTask.FromResult(_nextOffset);
    }

    /// <inheritdoc />
    public ValueTask<long> GetReadableHeadAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();
        return ValueTask.FromResult(DurableContiguousTailOffset());
    }

    /// <inheritdoc />
    public async ValueTask<long> GetPublishedHeadAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();

        // The head first: the wait covers the appends that had returned when it began.
        var head = DurableContiguousTailOffset();
        await _provider.WaitForAppendVisibilityAsync(_treeId, _shardIndex, cancellationToken).ConfigureAwait(true);
        return head;
    }

    /// <summary>
    /// The trim-aware number of live entries this shard persists: the entries
    /// between the lowest still-stored offset and the highest assigned offset,
    /// inclusive. Not a grain call. <see cref="GetResumeFloorAsync"/> no longer
    /// derives from this count, because the allocator it subtracts from runs
    /// ahead of persistence (issue #5205).
    /// </summary>
    internal async Task<long> GetLiveEntryCountAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();

        // The live entry count is `highest - lowest + 1` when the shard
        // holds at least one entry, otherwise zero. We read both
        // boundary offsets through the provider so the result reflects
        // the persisted footprint after any TrimAsync calls; `_nextOffset`
        // alone is trim-unaware. The two reads do not need to be a
        // consistent snapshot: a TrimAsync running concurrently can
        // only ever raise the lowest offset (never lower it), so a
        // brief race undercounts by at most the number of entries
        // trimmed between the two reads - a self-healing diagnostic
        // signal, not a correctness invariant.
        var highest = await _provider.GetHighestOffsetAsync(_treeId, _shardIndex, cancellationToken).ConfigureAwait(true);
        if (highest < 0)
        {
            return 0L;
        }
        var lowest = await _provider.GetLowestOffsetAsync(_treeId, _shardIndex, cancellationToken).ConfigureAwait(true);
        if (lowest < 0)
        {
            // Highest is set but lowest reports empty: every entry was
            // trimmed between the two reads. Live count is zero.
            return 0L;
        }
        var live = highest - lowest + 1L;
        return live < 0L ? 0L : live;
    }

    /// <inheritdoc />
    public async Task<long> GetResumeFloorAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();

        // Persisted state only (issue #5205): AppendAsync advances _nextOffset
        // before the provider stores the reserved offsets, so deriving the floor
        // from the allocator reported an in-flight reservation as trimmed data
        // and expired a still-valid cursor. The high-water mark is read first:
        // an append landing between the two reads then only raises what the
        // second read sees, so it can never push the floor past an offset that
        // was absent when the first read ran.
        var highest = await _provider.GetHighestOffsetAsync(_treeId, _shardIndex, cancellationToken).ConfigureAwait(true);
        if (highest < 0)
        {
            return 0L;
        }

        var lowest = await _provider.GetLowestOffsetAsync(_treeId, _shardIndex, cancellationToken).ConfigureAwait(true);
        var pastHighest = highest + 1L;

        // Nothing stored: every entry up to the monotonic high-water mark was
        // trimmed. A concurrent trim can also raise lowest past the sampled
        // high-water mark; cap the floor there either way.
        return lowest < 0 || lowest > pastHighest ? pastHighest : lowest;
    }

    /// <inheritdoc />
    public async Task<long> GetLowestRetainedSequenceAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();

        var lowest = await _provider.GetLowestOffsetAsync(_treeId, _shardIndex, cancellationToken).ConfigureAwait(true);
        return lowest < 0 ? -1L : lowest;
    }

    /// <inheritdoc />
    public async Task<long?> GetTrimWatermarkAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();

        if (!(TrimWatermarkSupportForTesting?.Invoke()
            ?? WalTrimWatermarkSupport.AllSilosMaintain(context.ActivationServices)))
        {
            return null;
        }

        var isAnnounced = WalTrimWatermarkSupport.AllSilosAnnounceTrims(context.ActivationServices);
        if (isAnnounced && _storedTrimWatermark is { } known && known >= _readCacheTrimFloor)
        {
            return known;
        }

        var incarnation = floorState.State?.Incarnation;
        var watermark = await CoalescedTrimWatermarkReadAsync().WaitAsync(cancellationToken).ConfigureAwait(true);
        RaiseReadCacheTrimFloor(watermark);
        _storedTrimWatermark = isAnnounced && floorState.State?.Incarnation == incarnation ? watermark : null;
        return watermark;
    }

    /// <summary>
    /// The watermark storage last answered (issue #7058). Every leaf that reads the log asks for it at
    /// every partition, and the Azure Table provider needs three requests to answer. Only a trim moves it,
    /// and each is announced first (<see cref="NoteTrimPendingAsync"/>), so it holds until one beyond it is.
    /// From then on storage is asked, until it has answered with that trim.
    /// </summary>
    private long? _storedTrimWatermark;

    /// <summary>
    /// Issue #6761: the tail probe behind every fall-off classification reads the
    /// watermark, and a provider read can cost several storage round trips, so N
    /// concurrent probes on one shard became N un-coalesced read sets into a
    /// saturated store. Callers that arrive while a read is in flight share one
    /// queued read that starts after it completes: every caller still observes a
    /// read that began after it arrived (joining the in-flight read could return a
    /// watermark from before a trim that completed first), and at most one provider
    /// read runs per shard. The shared read is not bound to any one caller's token.
    /// </summary>
    private Task<long?> CoalescedTrimWatermarkReadAsync()
    {
        if (_queuedTrimWatermarkRead is { } queued)
        {
            return queued;
        }

        if (_trimWatermarkRead is not { IsCompleted: false } running)
        {
            return _trimWatermarkRead = _provider.GetTrimWatermarkAsync(_treeId, _shardIndex, CancellationToken.None);
        }

        return _queuedTrimWatermarkRead = ReadTrimWatermarkAfterAsync(running);
    }

    private async Task<long?> ReadTrimWatermarkAfterAsync(Task prior)
    {
        // ForceYielding: the continuation must not run before the caller has
        // published this task as the queued read, or it would clear an unset slot.
        await prior.ConfigureAwait(
            ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext | ConfigureAwaitOptions.ForceYielding);
        _queuedTrimWatermarkRead = null;
        var read = _provider.GetTrimWatermarkAsync(_treeId, _shardIndex, CancellationToken.None);
        _trimWatermarkRead = read;
        return await read.ConfigureAwait(true);
    }

    private Task<long?>? _trimWatermarkRead;
    private Task<long?>? _queuedTrimWatermarkRead;

    /// <inheritdoc />
    public async Task<long?> RefreshTrimWatermarkAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();

        if (!(TrimWatermarkSupportForTesting?.Invoke()
            ?? WalTrimWatermarkSupport.AllSilosMaintain(context.ActivationServices)))
        {
            return null;
        }

        var refreshed = await _provider.RefreshTrimWatermarkAsync(_treeId, _shardIndex, cancellationToken).ConfigureAwait(true);
        RaiseReadCacheTrimFloor(refreshed);
        _storedTrimWatermark = refreshed;
        return refreshed;
    }

    /// <inheritdoc />
    public Task NoteTrimPendingAsync(long trimmedThrough, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Write);
        RaiseReadCacheTrimFloor(trimmedThrough);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task<long> GetTailOffsetAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();

        // Keep the same capability check and provider-read order as the separate
        // calls: a hole is not a trim when every silo maintains the watermark.
        if (await GetTrimWatermarkAsync(cancellationToken) is { } trimmedThrough)
        {
            var next = await GetNextSequenceAsync(cancellationToken);
            return trimmedThrough >= next - 1 ? next : trimmedThrough + 1;
        }

        var page = await ReadAsync(0, 1, cancellationToken);
        return page.Entries.Count == 0
            ? await GetNextSequenceAsync(cancellationToken)
            : page.Entries[0].Sequence;
    }

    /// <summary>Test seam: overrides the cluster-manifest check of <see cref="GetTrimWatermarkAsync"/>.</summary>
    internal Func<bool>? TrimWatermarkSupportForTesting { get; set; }

    /// <inheritdoc />
    [Obsolete("Use GetResumeFloorAsync instead. GetEntryCountAsync is not trim-aware and will be removed in a future minor version.", DiagnosticId = "LATTICE0001")]
    public Task<long> GetEntryCountAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();
        return Task.FromResult(_nextOffset);
    }

    /// <inheritdoc />
    public async Task<long> GetRetainedByteSizeAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();
        return await ReadRetainedBytesBoundedAsync(cancellationToken);
    }

    /// <inheritdoc />
    public async Task<long> GetPhysicalByteSizeAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();
        return await _provider
            .GetPhysicalByteSizeAsync(_treeId, _shardIndex, cancellationToken)
            .ConfigureAwait(true);
    }

    /// <inheritdoc />
    public async Task<(long Retained, long Physical)> GetByteSizesAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureInternalOrigin(LatticeOperation.Read);
        EnsureInitialized();
        var physical = await _provider
            .GetPhysicalByteSizeAsync(_treeId, _shardIndex, cancellationToken)
            .ConfigureAwait(true);
        var retained = await ReadRetainedBytesBoundedAsync(cancellationToken);
        return (retained, physical);
    }

    /// <summary>
    /// Whether this activation has zero-primed
    /// <see cref="LatticeMetrics.StorageUsageScansRefused"/> for its tree.
    /// </summary>
    private bool _usageScanRefusalsPrimed;

    /// <summary>
    /// Reads the partition's retained byte total under the silo's usage-scan
    /// bound (<see cref="LatticeOptions.MaxConcurrentWalUsageScansPerSilo"/>,
    /// issue #6017). The retained figure is a full manifest scan on the Azure
    /// Table provider, so this is the one read the bound exists for; the
    /// physical read beside it is not bounded. A scan that cannot take a slot
    /// within <see cref="WalUsageScanLimiter.AdmissionWait"/> is refused and
    /// reports <c>-1</c>, the "unavailable" sentinel every usage aggregator
    /// already handles. Without a registered limiter (a host that bypasses
    /// <c>AddLattice</c>) the read is unbounded, as before.
    /// </summary>
    private async Task<long> ReadRetainedBytesBoundedAsync(CancellationToken cancellationToken)
    {
        if (usageScanLimiter is not { } limiter)
        {
            return await _provider
                .GetRetainedByteSizeAsync(_treeId, _shardIndex, cancellationToken)
                .ConfigureAwait(true);
        }

        var metricTreeId = _treeTag.Value as string ?? _treeId;
        if (!_usageScanRefusalsPrimed)
        {
            _usageScanRefusalsPrimed = true;
            LatticeMetrics.PrimeStorageUsageScansRefused(metricTreeId);
        }

        if (!await limiter.TryEnterAsync(cancellationToken).ConfigureAwait(true))
        {
            LatticeMetrics.RecordStorageUsageScanRefusedSlot(metricTreeId);
            return -1L;
        }

        try
        {
            return await _provider
                .GetRetainedByteSizeAsync(_treeId, _shardIndex, cancellationToken)
                .ConfigureAwait(true);
        }
        finally
        {
            limiter.Release();
        }
    }

    /// <summary>
    /// Captures the current pending batch as a new in-flight flush at
    /// the tail of <see cref="_inFlight"/> and resets the pending
    /// state for new arrivals. Offset assignment ran under the grain
    /// turn in <see cref="AppendAsync"/>, so the new window is strictly
    /// above every existing in-flight window by construction.
    /// </summary>
    private void StartFlush()
    {
        List<ArraySegment<byte>> segments;
        List<long> offsets;
        LinkedListNode<InFlightFlush> node;
        InFlightFlush slot;
        int batchEntries;
        long batchBytes;
        int inFlightBefore;
        int pendingSegmentsBefore;
        lock (_stateGate)
        {
            if (_pendingSegments.Count == 0)
            {
                return;
            }

            pendingSegmentsBefore = _pendingSegments.Count;
            segments = _pendingSegments;
            offsets = _pendingOffsets;
            var acks = _pendingAcks;
            batchBytes = _pendingBatchSizeBytes;
            batchEntries = segments.Count;
            inFlightBefore = _inFlight.Count;
            _pendingSegments = RentSegmentList();
            _pendingOffsets = RentOffsetList();
            _pendingAcks = RentAckList();
            _pendingBatchSizeBytes = 0;

            slot = new InFlightFlush
            {
                StartOffset = offsets[0],
                EndOffsetExclusive = offsets[^1] + 1,
                Segments = segments,
                Offsets = offsets,
                Acks = acks,
                // Stamp the initial stage under _stateGate so
                // the watchdog observes a slot in _inFlight that already
                // has Stage=Created and a sensible StageStartedTicks.
                Stage = WalFlushStage.Created,
                StageStartedTicks = Stopwatch.GetTimestamp(),
                GatherStartedTicks = NoteFlushStartedLocked(),
            };
            node = _inFlight.AddLast(slot);
        }
        // Phase A horizontal-scaling diagnostics: published once per
        // captured flush, outside the gate to keep the lock window
        // tight. Three observations make it possible to distinguish
        // grain-side queueing from provider-side latency:
        //   * batch_entries / batch_bytes - how full is each flush?
        //   * in_flight - how parallel is this shard against the
        //     provider, given WalMaxPendingBatches?
        // The matching provider duration is recorded inside FlushAsync.
        LatticeMetrics.WalAppendBatchEntries.Record(
            batchEntries,
            new System.Diagnostics.TagList
            {
                _treeTag,
                _shardTag,
                _walPartitionsTag,
                _walMaxPendingBatchesTag,
                _tenantTag,
            });
        LatticeMetrics.WalAppendBatchBytes.Record(
            batchBytes,
            new System.Diagnostics.TagList
            {
                _treeTag,
                _shardTag,
                _walPartitionsTag,
                _walMaxPendingBatchesTag,
                _tenantTag,
            });
        LatticeMetrics.WalAppendInFlight.Record(
            inFlightBefore,
            new System.Diagnostics.TagList
            {
                _treeTag,
                _shardTag,
                _walPartitionsTag,
                _walMaxPendingBatchesTag,
                _tenantTag,
            });
        // StartFlush counter + pending-segments histogram. The counter
        // is incremented per StartFlush call so a wedge cohort can
        // distinguish "new flushes are being kicked off but slots never
        // drain" (counter rises while inFlight stays pinned -> slot-leak
        // class) from "the cap-cutover loop has stopped kicking flushes"
        // (counter flat while inFlight stays pinned -> kick-stall class).
        // The histogram observation of _pendingSegments.Count at the
        // moment the flush is captured gives the cohort the matching
        // back-pressure-absorption signal.
        LatticeMetrics.WalShardStartFlushCalls.Add(1, _treeTag, _shardTag, _tenantTag);
        LatticeMetrics.WalShardPendingSegments.Record(pendingSegmentsBefore, _treeTag, _shardTag, _tenantTag);
        slot.Task = FlushAsync(node);
    }

    private async Task FlushAsync(LinkedListNode<InFlightFlush> node)
    {
        // Preflight deadline. The post-yield body and the
        // synchronous setup that precedes the provider-call deadline
        // (lines below: parallel-array materialisation, stopwatch start,
        // provider-call CTS construction) are normally microseconds, but
        // a paused activation scheduler can leave the Task.Yield()
        // continuation un-scheduled indefinitely, pinning this slot in
        // _inFlight with NO deadline armed yet (the existing
        // WalFlushTimeout only covers the provider call, which has not
        // been issued). Constructing the preflight CTS BEFORE the yield
        // arms its timer before the scheduler-pause window opens, so a
        // paused continuation is caught even if it never runs.
        //
        // The CTS is checked immediately after the yield resumes; if it
        // fired during the pause the flush surfaces as TimeoutException
        // routed through HandleFlushFailureAsync, the slot drains, and
        // WalFlushPreflightTimeouts attributes the trip to (tree, shard).
        // The CTS is disposed in the outer finally below regardless of
        // path, so the timer is always released.
        var preflightTimeout = Options.WalFlushPreflightTimeout;
        using var preflightDeadline = preflightTimeout == Timeout.InfiniteTimeSpan
            ? null
            : new CancellationTokenSource(preflightTimeout);

        // Yield once before any provider call so this task is observably
        // incomplete by the time StartFlush stores the Task on the slot
        // (a synchronously-completing provider would otherwise run the
        // body inline and the slot's Task field would still be the
        // default Task<VoidTaskResult> placeholder when we attempt to
        // remove the node in the finally - the contract is "every slot
        // in _inFlight carries a Task that completes when its provider
        // call settles").
        await Task.Yield();

        if (AfterFlushYieldForTesting is { } afterYield && preflightDeadline is not null)
        {
            await afterYield(preflightDeadline.Token).ConfigureAwait(true);
        }

        // If the preflight CTS fired while the yield's continuation was
        // un-scheduled, surface a TimeoutException through the normal
        // failure handler so the slot drains and the chain recovers
        // rather than wedging at inFlight=WalMaxPendingBatches with no
        // fault and no activation recycle. The throw falls through to
        // the outer catch/finally (HandleFlushFailureAsync + slot
        // removal + list recycling), preserving the existing failure
        // accounting and pool hygiene.
        Exception? preflightFailure = null;
        if (preflightDeadline is not null && preflightDeadline.IsCancellationRequested)
        {
            LatticeMetrics.WalFlushPreflightTimeouts.Add(1, _treeTag, _shardTag, _tenantTag);
            // Issue #6865: no provider call was issued, so nothing was written; callers
            // receive a refused-before-work refusal carrying the deadline, never a bare
            // TimeoutException.
            preflightFailure = NotDispatchedRefusal(node.Value.StartOffset, node.Value.EndOffsetExclusive, new TimeoutException(
                $"WAL flush preflight for shard {_shardIndex} of tree '{_treeId}' "
                + $"offsets [{node.Value.StartOffset},{node.Value.EndOffsetExclusive}) "
                + $"exceeded the {preflightTimeout} preflight deadline "
                + $"({nameof(LatticeOptions.WalFlushPreflightTimeout)}); the grain "
                + $"scheduler did not resume the post-yield continuation in time, "
                + $"indicating a paused activation (startup reshard / membership change, "
                + $"non-cooperative scheduler work item, or mid-flush deactivation)."));
            Trace($"flush.preflight.timeout [{node.Value.StartOffset},{node.Value.EndOffsetExclusive}) timeout={preflightTimeout}");
        }

        var slot = node.Value;
        var segments = slot.Segments;
        var offsets = slot.Offsets;
        // Post-yield lifecycle stamp. If the preflight CTS fired,
        // skip the stamp - the failure path overwrites with FailureHandled
        // below. Otherwise the slot has passed the preflight wedge
        // window and is about to materialise the provider call.
        if (preflightFailure is null)
        {
            slot.Stage = WalFlushStage.Yielded;
            slot.StageStartedTicks = Stopwatch.GetTimestamp();
        }
        Trace($"flush.enter [{slot.StartOffset},{slot.EndOffsetExclusive})");
        try
        {
            if (preflightFailure is not null)
            {
                throw preflightFailure;
            }
            // Hand the encoded segments straight to the provider's
            // zero-copy overload. Providers that natively store binary
            // payloads (Azure Table Storage) skip the second encode
            // entirely; providers that need the WalEntry shape (or
            // third-party ones that have not overridden the new
            // overload) round-trip via the encoder's Decode path on the
            // default interface implementation.
            // Materialise parallel arrays for the provider call.
            // ReadOnlyMemory<T> needs a backing array, so we copy the
            // pooled list contents into two fresh arrays per flush.
            // The two arrays themselves are tiny relative to the
            // payload bytes the segments carry, and rented payload
            // buffers are still pooled; this copy is one O(N) array
            // walk per flush, not per entry.
            var encodedArray = segments.ToArray();
            var offsetsArray = offsets.ToArray();
            var providerStartTicks = Stopwatch.GetTimestamp();
            var providerCallReturned = false;
            CancellationTokenSource? drainAtFlush = null;
            try
            {
                // Bound the provider call with the configured flush
                // deadline. A provider call that hangs indefinitely (for
                // example against a partition left half-activated by a
                // placement/reshard race) would otherwise never settle,
                // so this slot would never be removed from _inFlight, the
                // chain would saturate at WalMaxPendingBatches, and every
                // subsequent append would back-pressure behind a flush
                // that can never complete - a steady-state stall with no
                // fault and no activation recycle. The deadline turns that
                // hang into a TimeoutException that the catch below routes
                // through the normal failure handler, which resynchronises
                // the tail and drains the chain.
                //
                // The bound is enforced *twice*, deliberately. The
                // deadline token is passed to the provider so a
                // co-operative provider stops its own work promptly. But
                // the grain ALSO bounds its own await with
                // Task.WaitAsync(token): a provider whose hang does not
                // observe the token - a non-cancellable SDK wait, an
                // internal retry loop that swallows cancellation, or a
                // genuinely wedged half-activated partition - would
                // otherwise leave the grain awaiting forever even though
                // the CTS has fired. WaitAsync abandons the un-cancellable
                // provider task (its slot is removed by the finally and
                // its eventual completion is harmlessly unobserved) so the
                // chain drains and recovery runs regardless of whether the
                // provider honours cancellation. This is the difference
                // between bounding the *call* and bounding the *wait*; only
                // the latter is wedge-proof.
                var flushTimeout = Options.WalFlushTimeout;
                // Link the per-flush deadline to the per-activation
                // drain cancellation source so a deactivation entering
                // at any point cancels the in-flight provider call
                // immediately rather than waiting for the natural
                // per-flush WalFlushTimeout deadline to fire. The drain
                // CTS is the same instance constructed at activation time
                // and signalled at OnDeactivateAsync entry, so the link
                // is captured here once and the deactivation cancels
                // every linked token in one shot regardless of when the
                // flush started.
                var drainSnapshot = _drainCts;
                drainAtFlush = drainSnapshot;
                using var deadline = (flushTimeout == Timeout.InfiniteTimeSpan, drainSnapshot) switch
                {
                    (true, null) => null,
                    (true, not null) => CancellationTokenSource.CreateLinkedTokenSource(drainSnapshot.Token),
                    (false, null) => new CancellationTokenSource(flushTimeout),
                    (false, not null) => LinkWithFlushTimeout(drainSnapshot.Token, flushTimeout),
                };
                Task? providerCall = null;
                try
                {
                    providerCall = _provider.AppendEncodedBatchAsync(
                        _treeId,
                        _shardIndex,
                        encodedArray.AsMemory(),
                        offsetsArray.AsMemory(),
                        encoder,
                        deadline?.Token ?? CancellationToken.None);
                    // Provider Task is in hand and the matching
                    // WalFlushTimeout deadline is armed; the wedge
                    // candidate "stuck inside the provider call" is now
                    // observable as Stage=ProviderCallIssued.
                    slot.Stage = WalFlushStage.ProviderCallIssued;
                    slot.StageStartedTicks = Stopwatch.GetTimestamp();
                    if (deadline is null)
                    {
                        await providerCall.ConfigureAwait(true);
                    }
                    else
                    {
                        await providerCall.WaitAsync(deadline.Token).ConfigureAwait(true);
                    }
                    // Provider await resumed (success path). The wedge
                    // candidate "stuck after the provider returned but
                    // before slot removal" is observable as
                    // Stage=ProviderCallReturned.
                    slot.Stage = WalFlushStage.ProviderCallReturned;
                    slot.StageStartedTicks = Stopwatch.GetTimestamp();
                    providerCallReturned = true;
                }
                catch (OperationCanceledException oce)
                    when (deadline is not null && deadline.IsCancellationRequested)
                {
                    // The bounded wait gave up on the provider call, but the
                    // call itself may still land. Record it so a move quiesce
                    // does not report a stable tail while it is outstanding,
                    // and so no read passes its window until it settles (#4621).
                    TrackAbandonedWindow(slot.StartOffset, slot.EndOffsetExclusive, providerCall);
                    // Distinguish the two cancellation sources so the
                    // surfaced TimeoutException attributes the trip to
                    // the actually-firing deadline rather than blaming
                    // WalFlushTimeout when the drain CTS was the
                    // cause. drainSnapshot is captured up-front (same
                    // value the deadline was linked to); a null
                    // drainSnapshot means there's no linked drain and
                    // only the flush-timer could have fired.
                    if (drainSnapshot is not null && drainSnapshot.IsCancellationRequested)
                    {
                        // Issue #6865: the provider call was in flight when the drain
                        // cancelled it, so it may still land; its outcome is unknown,
                        // exactly as at the flush deadline below.
                        throw StorageFaultRefusal(
                            slot.StartOffset,
                            slot.EndOffsetExclusive,
                            new TimeoutException(
                                $"WAL flush for shard {_shardIndex} of tree '{_treeId}' "
                                + $"offsets [{slot.StartOffset},{slot.EndOffsetExclusive}) "
                                + $"was cancelled by the per-activation deactivation drain "
                                + $"({nameof(LatticeOptions.WalDrainBudget)}); the in-flight provider "
                                + $"call observed cancellation at drain entry.", oce));
                    }
                    // Issue #6863: the provider call was in flight when the deadline
                    // gave up on it, so its write may yet land - the same unknown
                    // outcome as a transient provider fault, surfaced the same way.
                    // The deadline's TimeoutException is the inner exception, and the
                    // cancellation the provider may have marked is inside that, so
                    // the unknown-outcome fence still finds it through the chain.
                    throw StorageFaultRefusal(
                        slot.StartOffset,
                        slot.EndOffsetExclusive,
                        new TimeoutException(
                            $"WAL flush for shard {_shardIndex} of tree '{_treeId}' "
                            + $"offsets [{slot.StartOffset},{slot.EndOffsetExclusive}) "
                            + $"exceeded the {flushTimeout} flush deadline "
                            + $"({nameof(LatticeOptions.WalFlushTimeout)}).", oce));
                }
                catch (Exception providerFault) when (IsTransientStorageFault(providerFault))
                {
                    // Issue #6863: a transient provider fault reaches every write it
                    // fails as one backend-neutral, retryable type, carrying the
                    // provider's exception, rather than as the provider's own type.
                    throw StorageFaultRefusal(slot.StartOffset, slot.EndOffsetExclusive, providerFault);
                }
            }
            finally
            {
                // Record provider duration on both success and fault
                // so the histogram covers the throttled / faulted tail
                // as well as the happy path. The HandleFlushFailureAsync
                // catch below subsumes the fault accounting downstream.
                var providerElapsedTicks = Stopwatch.GetTimestamp() - providerStartTicks;
                var providerMs = Stopwatch.GetElapsedTime(providerStartTicks).TotalMilliseconds;

                // Epic #6907 (#6909): the append as a foreground call on the
                // account it writes. A deactivation drain cancelling the call
                // is this activation's own doing, not a storage failure.
                _storagePressure?.Record(
                    StorageCallKind.Foreground,
                    providerElapsedTicks,
                    failed: !providerCallReturned && drainAtFlush?.IsCancellationRequested != true);
                LatticeMetrics.WalAppendProviderDuration.Record(
                    providerMs,
                    new System.Diagnostics.TagList
                    {
                        _treeTag,
                        _shardTag,
                        _walPartitionsTag,
                        _walMaxPendingBatchesTag,
                        _tenantTag,
                    });

                // Flush-latency classifier input (opt-in via
                // LatticeOptions.WalSaturationFlushLatencyThreshold).
                // When the per-flush wall-clock duration met or exceeded
                // the configured threshold, increment the per-(tree,
                // shard) trip counter the silo-scoped saturation
                // sampler reads. The threshold is read off the live
                // IOptionsMonitor so a runtime change takes effect on
                // the next flush. A null threshold leaves the counter
                // unchanged - the input is disabled and the historical
                // three-input classifier behaviour is observed exactly.
                if (Options.WalSaturationFlushLatencyThreshold is { } flushLatencyThreshold
                    && providerMs >= flushLatencyThreshold.TotalMilliseconds)
                {
                    WalCommitLogWriter.RecordFlushLatencyTrip(_treeId, _shardIndex);
                }
            }

            // Apply our acks unless a failure handler explicitly faulted
            // this slot. We deliberately key off the per-slot
            // FaultedByFailure flag rather than the global _stickyFailure
            // latch: a slot ordered AFTER the failed window had its acks
            // faulted by HandleFlushFailureAsync (its provider call may
            // have committed against an orphaned offset window that the
            // post-failure resync rolls back), so it must skip. But a
            // slot ordered BEFORE the failed window committed durably and
            // is NOT touched by any failure handler - it must still honour
            // its acks even though a *later* flush latched the sticky
            // failure in the meantime. Keying off the global latch here
            // would strand those predecessor acks (nobody results or
            // faults them) and wedge their callers forever.
            // Decoded outside the lock and before the segments go back to the
            // pool; published only with the acks, so the cache holds nothing
            // that was not acknowledged durable.
            byte[][] readCacheBytes = Array.Empty<byte[]>();
            var readCacheBatch = slot.FaultedByFailure ? null : DecodeForReadCache(encodedArray, offsetsArray, out readCacheBytes);
            bool faultedByFailure;
            lock (_stateGate)
            {
                faultedByFailure = slot.FaultedByFailure;
                if (!faultedByFailure)
                {
                    // Issue #6979: one step. An acknowledged record is always at or below
                    // the highest stored offset and in no open window, which is what lets
                    // an opening leaf find it above an earlier append that is still open.
                    _highestStored = Math.Max(_highestStored, slot.EndOffsetExclusive - 1);
                    NoteFlushLandedLocked(slot.GatherStartedTicks);
                    if (node.List is not null)
                    {
                        _inFlight.Remove(node);
                    }

                    for (var i = 0; i < slot.Acks.Count; i++)
                    {
                        slot.Acks[i].TrySetResult(offsets[i]);
                    }

                    if (readCacheBatch is not null)
                    {
                        PublishToReadCacheLocked(readCacheBatch, readCacheBytes);
                    }
                }
            }
            if (!faultedByFailure)
            {
                Trace($"flush.ok    [{slot.StartOffset},{slot.EndOffsetExclusive}) -> set {slot.Acks.Count} TCS results");
                // Success path's terminal lifecycle stamp. The slot left
                // the chain with its acks.
                slot.Stage = WalFlushStage.AcksApplied;
                slot.StageStartedTicks = Stopwatch.GetTimestamp();
            }
            else
            {
                Trace($"flush.ok    [{slot.StartOffset},{slot.EndOffsetExclusive}) but slot faulted - SKIP TCS results");
            }
        }
        catch (Exception ex)
        {
            Trace($"flush.fail  [{slot.StartOffset},{slot.EndOffsetExclusive}) ex={ex.GetType().Name}: {ex.Message}");

            // A provider fault whose outcome is unknown can still land the window
            // after the resync has read the tail (issue #6116), so it is fenced as
            // an abandoned window until the provider proves it settled: the
            // resync re-seeds past it and no read passes it in the meantime.
            if (WalAppendOutcomeUnknown.Find(ex) is { } unknown)
            {
                TrackAbandonedWindow(slot.StartOffset, slot.EndOffsetExclusive, unknown.Settled);
            }

            await HandleFlushFailureAsync(node, ex).ConfigureAwait(true);
            // Failure path's terminal lifecycle stamp. A slot observed
            // at FailureHandled has had its sticky-failure published and
            // is about to be removed by the outer finally.
            slot.Stage = WalFlushStage.FailureHandled;
            slot.StageStartedTicks = Stopwatch.GetTimestamp();
        }
        finally
        {
            // Always remove our slot from the chain when our provider
            // call settles, even if a predecessor's failure handler
            // already faulted our acks. The chain is the durable record
            // of "what is still in motion against the provider". A slot
            // that applied its acks was removed with them.
            //
            // Recycle the per-flush lists into the per-grain pool only
            // when the failure latch is clear and no handler has marked
            // this slot: with two failures at once the handler of the later
            // one clears the latch while that of the earlier one still waits
            // for this slot, and has its callers to fault. In the failure path,
            // HandleFlushFailureAsync (the failed slot's own handler or
            // a predecessor's, depending on which threw) still
            // references slot.Acks via failedAcks / laterSlots until it
            // finishes faulting TCSs, and clearing the list would lose
            // the TCSs before faulting. In the steady state with no
            // failure the success path is exclusive owner of both
            // lists and recycling eliminates the per-flush allocations.
            lock (_stateGate)
            {
                if (node.List is not null)
                {
                    _inFlight.Remove(node);
                }
                if (_stickyFailure is null && !slot.FaultedByFailure)
                {
                    // Return rented byte arrays to the ArrayPool before
                    // clearing the segment list so the pool sees them
                    // once and only once per batch.
                    for (var i = 0; i < segments.Count; i++)
                    {
                        ReturnSegment(segments[i]);
                    }
                    ReturnSegmentList(segments);
                    ReturnOffsetList(offsets);
                    ReturnAckList(slot.Acks);
                }
            }
        }

        // Drain a follow-on batch that accumulated while we were in
        // flight. Done outside the try/finally so a fresh flush failure
        // is observed cleanly by its own callers. Snapshot the relevant
        // state under the gate to make the trigger decision; kick a
        // flush whenever the chain has spare capacity below
        // WalMaxPendingBatches and a pending batch is waiting. With
        // cap = 1 `< maxPending` is identical to the previous
        // "chain fully drained" predicate (the slot that just settled
        // is already removed above, so _inFlight.Count == 0 holds at
        // this point under cap = 1).
        bool kickFollowOn;
        lock (_stateGate)
        {
            kickFollowOn = _stickyFailure is null
                && _pendingSegments.Count > 0
                && _inFlight.Count < Options.WalMaxPendingBatches;
        }
        if (kickFollowOn)
        {
            StartFlush();
        }
    }

    /// <summary>
    /// Handles a failure observed by the flush owning <paramref name="failedNode"/>.
    /// Latches the sticky failure, captures every TCS that needs to be
    /// faulted (failed window + later windows + pending), drains every
    /// later in-flight slot, reconciles any half-committed multi-phase
    /// backend state and re-synchronises <see cref="_nextOffset"/>
    /// from the provider's authoritative tail, clears the sticky latch,
    /// and only *then* faults the captured TCSs. The fault-after-resync
    /// order means a caller that catches the surfaced exception and
    /// immediately retries observes a fully-resynced grain rather than
    /// a still-latched one, which preserves the sequential-test pattern
    /// "throw, switch backend, retry succeeds at the rolled-back offset"
    /// without the test having to spin on the sticky latch.
    /// <para>
    /// The resync reconciles before reading the tail, exactly as
    /// activation recovery does (#824). A surfaced phase-1 fault can
    /// leave durable phase-1 entry rows committed <i>above</i> the
    /// phase-2 TAIL (a lost-response or brown-out timeout whose
    /// transaction actually landed). Reading the bare TAIL would rewind
    /// <see cref="_nextOffset"/> beneath those still-durable rows, so
    /// the next coalesced flush would re-drive divergent content onto
    /// their occupied offsets and trigger the unprovable-409 conflict
    /// storm. Reconciling first rolls those contiguous phase-1 orphans
    /// forward (or rolls gapped ones back), so the tail read resumes
    /// from the durable phase-1 tail rather than the stale phase-2 one.
    /// </para>
    /// </summary>
    private async Task HandleFlushFailureAsync(LinkedListNode<InFlightFlush> failedNode, Exception ex)
    {
        List<TaskCompletionSource<long>> failedAcks;
        List<InFlightFlush> laterSlots;
        List<TaskCompletionSource<long>> stalePending;
        bool opensEpisode;
        lock (_stateGate)
        {
            // Latch sticky immediately so any concurrent append running on
            // a subsequent grain turn fails fast and does not claim offsets
            // we are about to roll back.
            opensEpisode = _stickyFailure is null;
            _stickyFailure ??= ex;

            // Capture the TCS lists to fault later. We deliberately defer
            // faulting until after the resync (see the method summary).
            // Mark the failed slot and every slot ordered after it so
            // their FlushAsync success paths skip applying results: their
            // offset windows are about to be rolled back by the resync.
            // Predecessor slots are deliberately left unmarked - they
            // committed durably and must still result even though we are
            // latching the sticky failure here.
            failedAcks = failedNode.Value.Acks;
            failedNode.Value.FaultedByFailure = true;
            laterSlots = new List<InFlightFlush>();
            for (var n = failedNode.Next; n is not null; n = n.Next)
            {
                n.Value.FaultedByFailure = true;
                laterSlots.Add(n.Value);
            }
            Trace($"failure.handle failed=[{failedNode.Value.StartOffset},{failedNode.Value.EndOffsetExclusive}) laterSlots={laterSlots.Count} pendingAcks={_pendingAcks.Count}");

            // Reset pending state immediately so any append that races in
            // on a future grain turn (and would otherwise be admitted by
            // the cap loop) sees an empty pending and short-circuits on
            // _stickyFailure instead. We hold the stale TCSs locally for
            // post-resync faulting. The pre-existing pending segments
            // are dropped (their backing buffers are returned to the
            // pool below) because the failure handler is the only writer
            // that mutates _pendingSegments after the latch was taken.
            stalePending = _pendingAcks;
            for (var i = 0; i < _pendingSegments.Count; i++)
            {
                ReturnSegment(_pendingSegments[i]);
            }
            ReturnSegmentList(_pendingSegments);
            ReturnOffsetList(_pendingOffsets);
            _pendingSegments = RentSegmentList();
            _pendingOffsets = RentOffsetList();
            _pendingAcks = RentAckList();
            _pendingBatchSizeBytes = 0;
        }

        if (opensEpisode)
        {
            LogStickyEpisodeOpened(failedNode.Value, ex);
        }

        // Wait for every other in-flight slot to settle (their tasks
        // may still be observing their own provider calls) before we
        // resync, so GetHighestOffsetAsync sees a stable tail.
        foreach (var slot in laterSlots)
        {
            try { await slot.Task.ConfigureAwait(true); } catch { /* surfaced via TCSs below */ }
        }

        // Resync _nextOffset from the provider. Concurrent flushes
        // before this one may have already committed against later
        // offset windows, so the dense-offset invariant is restored
        // against the provider's real tail rather than the failed
        // window's start.
        try
        {
            // Bound the resync with the same flush deadline. If the
            // original flush hung against a wedged partition, the tail
            // read (and the reconcile below) can hang the same way;
            // without a ceiling the failure handler itself would never
            // complete, the later in-flight slots it is draining would
            // stay parked, and the recovery would wedge in place of the
            // flush it was meant to rescue.
            var resyncTimeout = Options.WalFlushTimeout;

            // Snapshot the abandoned windows still in motion before reading the
            // tail (issue #5799): one that lands and settles after the read is in
            // neither the tail nor the record by the time the allocator is re-seeded.
            var abandonedEndBeforeRead = UnsettledAbandonedEnd();

            // Likewise for a predecessor slot still in motion (issue #6342): it is
            // not awaited here (its own failure handler would await this slot as a
            // later slot), so it may land after the tail read, or still be writing
            // when the allocator is re-seeded. Either way its window must not be
            // reissued.
            long? predecessorEndBeforeRead;
            lock (_stateGate)
            {
                predecessorEndBeforeRead = InFlightPredecessorEndLocked();
            }

            // Reconcile before reading the tail, mirroring activation
            // recovery (OnActivateAsync). A surfaced phase-1 fault can
            // leave durable phase-1 entry rows above the phase-2 TAIL;
            // reconciling rolls those contiguous orphans forward (or
            // gapped ones back) so the tail read below resumes from the
            // durable phase-1 tail. Without this the resync would rewind
            // beneath the still-durable rows and the next coalesced flush
            // would re-drive divergent content onto their offsets,
            // igniting the unprovable-409 conflict storm (#824). A
            // single-transaction backend inherits the interface's no-op
            // ReconcileAsync, so this is free there.
            //
            // Ordering (issue #5825): reads interleave with this resync, but
            // every read is clamped to _highestStored, which is raised only
            // below, after reconciliation - including its fence on a
            // predecessor's late commits - and the tail read have completed.
            // Raising _highestStored any earlier would let a reader pass a
            // hole before the fence has moved.
            using (var reconcileDeadline = resyncTimeout == Timeout.InfiniteTimeSpan
                ? null
                : new CancellationTokenSource(resyncTimeout))
            {
                await _provider.ReconcileAsync(
                    _treeId,
                    _shardIndex,
                    reconcileDeadline?.Token ?? CancellationToken.None).ConfigureAwait(true);
            }

            using var deadline = resyncTimeout == Timeout.InfiniteTimeSpan
                ? null
                : new CancellationTokenSource(resyncTimeout);
            var highest = await _provider.GetHighestOffsetAsync(
                _treeId,
                _shardIndex,
                deadline?.Token ?? CancellationToken.None).ConfigureAwait(true);
            lock (_stateGate)
            {
                var next = RecoveredNextOffsetPastAbandoned(highest, abandonedEndBeforeRead);
                if (predecessorEndBeforeRead is { } before && before > next)
                {
                    next = before;
                }

                if (InFlightPredecessorEndLocked() is { } now && now > next)
                {
                    next = now;
                }

                _nextOffset = next;
                _highestStored = highest;
                ResetReadZonesLocked();
                ResetReadCacheLocked();
                _stickyFailure = null;
            }
        }
        catch (Exception resyncFailure)
        {
            // If even the resync fails we keep _stickyFailure latched
            // so callers continue to see the original fault, and ask for
            // deactivation so the next activation reconciles and resyncs
            // from scratch. Without the request nothing ever retires this
            // activation while traffic keeps it warm, so one failed resync
            // wedged the shard - every later append rethrew the latched
            // fault indefinitely (#3348).
            Trace($"failure.resync_failed {resyncFailure.GetType().Name}");
            context.Deactivate(new DeactivationReason(
                DeactivationReasonCode.ApplicationRequested,
                "WAL post-failure resync failed"));
        }

        // Fault every captured TCS now that the grain is in a
        // consistent post-failure state. Callers that catch the
        // surfaced exception and retry immediately will observe a
        // fully-resynced _nextOffset.
        Trace($"failure.fault  failed.acks={failedAcks.Count} later.slots={laterSlots.Count} stale.pending={stalePending.Count}");
        for (var i = 0; i < failedAcks.Count; i++)
        {
            failedAcks[i].TrySetException(ex);
        }
        foreach (var slot in laterSlots)
        {
            var acks = slot.Acks;
            for (var i = 0; i < acks.Count; i++)
            {
                acks[i].TrySetException(ex);
            }
        }
        for (var i = 0; i < stalePending.Count; i++)
        {
            stalePending[i].TrySetException(ex);
        }
    }

    /// <summary>
    /// One slot in the in-flight flush chain. Carries the offset
    /// window it owns, the encoded payload segments and parallel
    /// offsets handed to the provider, the ack TCSs parked against
    /// the slot, and the task that completes when the provider's
    /// <c>AppendEncodedBatchAsync</c> for this slot has settled.
    /// </summary>
    private sealed class InFlightFlush
    {
        public long StartOffset { get; init; }
        public long EndOffsetExclusive { get; init; }
        public required List<ArraySegment<byte>> Segments { get; init; }
        public required List<long> Offsets { get; init; }
        public required List<TaskCompletionSource<long>> Acks { get; init; }

        /// <summary>When the flush started, on <see cref="GatherClock"/>.</summary>
        public long GatherStartedTicks { get; init; }
        public Task Task { get; set; } = System.Threading.Tasks.Task.CompletedTask;

        /// <summary>
        /// Set by <see cref="WalShardGrain.HandleFlushFailureAsync"/> (under
        /// <c>_stateGate</c>) on the failed slot and every slot ordered
        /// after it. A slot so marked must NOT apply its ack results in the
        /// <see cref="WalShardGrain.FlushAsync"/> success path even if its
        /// provider call committed, because the post-failure resync rolls
        /// its offset window back; the failure handler faults its acks
        /// instead. Predecessor slots are never marked: they committed
        /// durably and result normally regardless of a later flush's
        /// failure. Keying the success-path skip off this per-slot flag
        /// rather than the global <c>_stickyFailure</c> latch prevents a
        /// predecessor's acks from being stranded (neither resulted nor
        /// faulted) when a later flush latches the failure first.
        /// </summary>
        public bool FaultedByFailure;

        /// <summary>
        /// Lifecycle stamp. Updated at every milestone in
        /// <see cref="WalShardGrain.FlushAsync"/> so a wedged head slot
        /// can be attributed to the exact code region it is stuck at via
        /// an out-of-process ClrMD walk (e.g. the azure-throughput
        /// silo's <c>StallWatchdog</c>). The default value is
        /// <see cref="WalFlushStage.Created"/>, set when the slot is
        /// constructed in <c>StartFlush</c> before the flush task is
        /// kicked off; subsequent stages overwrite it as the flush
        /// progresses. Read by the watchdog without grabbing
        /// <see cref="_stateGate"/> - a torn read is acceptable because
        /// any value the field carries names a real point in the state
        /// machine the slot has visited, and the watchdog is
        /// observation-only.
        /// </summary>
        public WalFlushStage Stage;

        /// <summary>
        /// Lifecycle stamp companion. <see cref="Stopwatch.GetTimestamp"/>
        /// captured each time <see cref="Stage"/> is updated, so the
        /// watchdog can report how long the slot has been stuck at its
        /// current stage. Two writes per milestone, no allocations.
        /// </summary>
        public long StageStartedTicks;
    }

    /// <summary>
    /// Lifecycle stage for an <see cref="InFlightFlush"/> slot.
    /// Updated at every milestone in <see cref="FlushAsync"/> so an
    /// out-of-process ClrMD walk can attribute a wedged head slot to
    /// the exact code region it is stuck at.
    /// <list type="bullet">
    ///   <item><description><see cref="Created"/> - slot constructed in
    ///   <see cref="StartFlush"/>, added to <c>_inFlight</c>, and
    ///   <c>FlushAsync</c> kicked off but its body has not yet been
    ///   reached.</description></item>
    ///   <item><description><see cref="Yielded"/> - <c>FlushAsync</c>
    ///   resumed after <c>await Task.Yield()</c> and passed the
    ///   preflight-deadline check. Synchronous setup (array materialisation,
    ///   provider-call CTS construction) follows.</description></item>
    ///   <item><description><see cref="ProviderCallIssued"/> - the
    ///   provider's <c>AppendEncodedBatchAsync</c> Task has been
    ///   returned and the <c>await</c> is about to start. The matching
    ///   <c>WalFlushTimeout</c> deadline is armed.</description></item>
    ///   <item><description><see cref="ProviderCallReturned"/> - the
    ///   provider call's await resumed (either successfully or via the
    ///   flush-timeout catch). Ack-application or failure-handling
    ///   follows.</description></item>
    ///   <item><description><see cref="AcksApplied"/> - on the success
    ///   path, every per-entry ack TCS has been satisfied with its
    ///   offset.</description></item>
    ///   <item><description><see cref="FailureHandled"/> - on the
    ///   failure path, <c>HandleFlushFailureAsync</c> has run and the
    ///   sticky failure has been published to every parked TCS.</description></item>
    /// </list>
    /// </summary>
    internal enum WalFlushStage : byte
    {
        Created = 0,
        Yielded = 1,
        ProviderCallIssued = 2,
        ProviderCallReturned = 3,
        AcksApplied = 4,
        FailureHandled = 5,
    }

    /// <summary>
    /// Rents a cleared encoded-segment list from the per-grain pool,
    /// or allocates a fresh one if the pool is empty. Must be called
    /// under <see cref="_stateGate"/>.
    /// </summary>
    private List<ArraySegment<byte>> RentSegmentList()
    {
        if (_segmentListPool.Count > 0)
        {
            return _segmentListPool.Pop();
        }
        return new List<ArraySegment<byte>>();
    }

    /// <summary>
    /// Rents a cleared offset list from the per-grain pool, or
    /// allocates a fresh one if the pool is empty. Must be called
    /// under <see cref="_stateGate"/>.
    /// </summary>
    private List<long> RentOffsetList()
    {
        if (_offsetListPool.Count > 0)
        {
            return _offsetListPool.Pop();
        }
        return new List<long>();
    }

    /// <summary>
    /// Rents a cleared ack-TCS list from the per-grain pool, or
    /// allocates a fresh one if the pool is empty. Must be called
    /// under <see cref="_stateGate"/>.
    /// </summary>
    private List<TaskCompletionSource<long>> RentAckList()
    {
        if (_ackListPool.Count > 0)
        {
            return _ackListPool.Pop();
        }
        return new List<TaskCompletionSource<long>>();
    }

    /// <summary>
    /// Returns a no-longer-needed segment list to the pool. The caller
    /// must guarantee no other reference to the list survives. Lists
    /// that exceed the pool depth are dropped to the GC; lists whose
    /// backing array has grown unusually large are also dropped to keep
    /// the pool's resident footprint bounded. Must be called under
    /// <see cref="_stateGate"/>.
    /// </summary>
    private void ReturnSegmentList(List<ArraySegment<byte>> list)
    {
        if (_segmentListPool.Count >= MaxPoolDepth || list.Capacity > 4096)
        {
            return;
        }
        list.Clear();
        _segmentListPool.Push(list);
    }

    /// <summary>
    /// Returns a no-longer-needed offset list to the pool. Same
    /// contract as <see cref="ReturnSegmentList"/>.
    /// </summary>
    private void ReturnOffsetList(List<long> list)
    {
        if (_offsetListPool.Count >= MaxPoolDepth || list.Capacity > 4096)
        {
            return;
        }
        list.Clear();
        _offsetListPool.Push(list);
    }

    /// <summary>
    /// Returns a rented byte buffer underlying an encoded segment to
    /// <see cref="LargeBufferRental"/>, which pools it only while it is small. The grain hands the
    /// segment to the provider on flush; once the provider's call
    /// settles (success or failure), the buffer is no longer needed
    /// because the storage layer has either captured the bytes
    /// verbatim into its own row or persisted them in its own buffer.
    /// </summary>
    private static void ReturnSegment(ArraySegment<byte> segment)
    {
        if (segment.Array is { Length: > 0 } array)
        {
            LargeBufferRental.Return(array);
        }
    }

    /// <summary>
    /// Returns a no-longer-needed ack list to the pool. Same contract
    /// as <see cref="ReturnSegmentList"/>.
    /// </summary>
    private void ReturnAckList(List<TaskCompletionSource<long>> list)
    {
        if (_ackListPool.Count >= MaxPoolDepth || list.Capacity > 4096)
        {
            return;
        }
        list.Clear();
        _ackListPool.Push(list);
    }

    /// <summary>
    /// Constructs a linked <see cref="CancellationTokenSource"/> that
    /// cancels when either the drain token <paramref name="drainToken"/>
    /// fires or the <paramref name="flushTimeout"/> deadline elapses.
    /// Extracted into a named helper so the
    /// <see cref="FlushAsync"/> deadline-construction switch stays a
    /// pure expression and the (timer-armed, drain-linked) shape lands
    /// in one place. <c>CancellationTokenSource.CancelAfter</c> arms
    /// the timer after construction; the linked source is returned
    /// already linked, then <c>CancelAfter</c> arms the flush deadline
    /// on top so either cause cancels the same token.
    /// </summary>
    private static CancellationTokenSource LinkWithFlushTimeout(
        CancellationToken drainToken,
        TimeSpan flushTimeout)
    {
        var linked = CancellationTokenSource.CreateLinkedTokenSource(drainToken);
        linked.CancelAfter(flushTimeout);
        return linked;
    }

    private void EnsureInitialized()
    {
        if (!_initialized)
        {
            throw new InvalidOperationException(
                $"{nameof(WalShardGrain)} has not been initialized. The grain is normally activated by Orleans, "
                + $"which calls {nameof(OnActivateAsync)}; unit tests may bypass that by calling {nameof(InitializeForTestingAsync)}.");
        }
    }

    /// <summary>
    /// Throws <see cref="LatticeWalQuiescingException"/> when this activation is
    /// fenced for an in-progress placement move. If the fence lease has expired
    /// (the move coordinator failed mid-move), self-heals by requesting
    /// deactivation so the next activation re-resolves placement from the
    /// durable pin, then throws so the caller retries against the fresh
    /// activation.
    /// </summary>
    private void ThrowIfMoveFenced()
    {
        bool fenced;
        long deadlineTicks;
        lock (_stateGate)
        {
            fenced = _moveFenced;
            deadlineTicks = _fenceDeadlineTicks;
        }
        if (!fenced)
        {
            return;
        }

        if (Stopwatch.GetTimestamp() < deadlineTicks)
        {
            throw new LatticeWalQuiescingException(
                $"WAL shard {_treeId}/{_shardIndex} is quiesced for a placement move; retry shortly.");
        }

        // Lease expired without a cutover: keep the fence raised and request
        // deactivation. We deliberately do NOT clear _moveFenced here - because
        // the append methods are [AlwaysInterleave], clearing the flag before
        // the activation is actually gone would open a window in which an
        // interleaved append slips through and writes to the stale cached
        // provider (catastrophic if the move has, by then, flipped the pin).
        // The fence therefore holds until this activation dies; the next
        // activation re-resolves placement from the durable pin (resuming on the
        // old provider if the move aborted, or routing to the new provider if
        // the pin was already flipped). If the move's durable fence is still in
        // the pin, that activation releases it when its lease has lapsed and
        // otherwise comes up fenced itself (issue #4525).
        Trace($"move.quiesce.lease_expired tree={_treeId} shard={_shardIndex}");
        context.Deactivate(new DeactivationReason(
            DeactivationReasonCode.ApplicationRequested,
            "WAL move quiesce lease expired"));
        throw new LatticeWalQuiescingException(
            $"WAL shard {_treeId}/{_shardIndex} quiesce lease expired; re-resolving placement.");
    }

    /// <inheritdoc />
    public async Task<WalMoveQuiesceResult> QuiesceForMoveAsync(
        long expectedPlacementVersion, TimeSpan lease, CancellationToken cancellationToken)
    {
        EnsureInternalOrigin(LatticeOperation.Admin);
        EnsureInitialized();

        // Abort (without fencing) only when this activation has resolved a
        // placement *newer* than the coordinator's expected version: it has
        // already moved past the move the coordinator is planning, so quiescing
        // it could fence the wrong provider. A *lagging* activation (an older
        // resolved version) is safe to quiesce: the placement version is global
        // per tree, so a partition the coordinator is not moving keeps the same
        // provider across the version bump, and any partition that *was* remapped
        // by an intervening move was force-deactivated and would re-resolve to
        // the new version rather than linger here. Without this, moving any
        // partition after the tree's first move (which advances the global
        // version) would spuriously abort against shards still on the old
        // version - exactly the case a multi-partition batch hits.
        if (WalMoveFenceCore.ShouldAbortStaleQuiesce(_placementVersion, expectedPlacementVersion))
        {
            return new WalMoveQuiesceResult(
                Quiesced: false,
                HighestOffsetInclusive: -1,
                ObservedPlacementVersion: _placementVersion,
                ProviderKey: _providerKey);
        }

        // Raise the fence so new offset assignments are refused, then flush the
        // pending batch and drain every in-flight flush so the source tail is
        // stable before the coordinator copies it.
        var leaseTicks = lease <= TimeSpan.Zero
            ? long.MaxValue
            : SaturatingStopwatchDeadlineTicks(Stopwatch.GetTimestamp(), lease);
        bool hasPending;
        lock (_stateGate)
        {
            _moveFenced = true;
            _fenceDeadlineTicks = leaseTicks;
            hasPending = _pendingSegments.Count > 0;
        }
        if (hasPending)
        {
            StartFlush();
        }
        await DrainInFlightAsync(Options.WalDrainBudget).ConfigureAwait(true);

        // The drain budget may have force-faulted slots whose provider writes are
        // still running, and an earlier flush deadline - of this activation or of
        // a predecessor of the same shard in this process - may have abandoned a
        // call that has not settled. Either can still land after the tail below is
        // read, so the tail is not stable: refuse to report it (issues #4525,
        // #4699).
        if (HasOutstandingProviderWork())
        {
            Trace($"move.quiesce.drain_incomplete tree={_treeId} shard={_shardIndex}");
            return new WalMoveQuiesceResult(
                Quiesced: false,
                HighestOffsetInclusive: -1,
                ObservedPlacementVersion: _placementVersion,
                ProviderKey: _providerKey,
                DrainIncomplete: true);
        }

        // The tail reported below is what the coordinator copies, so it must be
        // readable, not merely durable: a provider may count a returned batch in
        // its highest offset before it publishes the batch to readers (the Azure
        // Table provider until the batch's manifest commit lands). Only this
        // silo's provider instance knows what it has yet to publish (#5470).
        await _provider
            .WaitForAppendVisibilityAsync(_treeId, _shardIndex, cancellationToken)
            .ConfigureAwait(true);

        var highest = await _provider
            .GetHighestOffsetAsync(_treeId, _shardIndex, cancellationToken)
            .ConfigureAwait(true);
        return new WalMoveQuiesceResult(
            Quiesced: true,
            HighestOffsetInclusive: highest,
            ObservedPlacementVersion: _placementVersion,
            ProviderKey: _providerKey);
    }

    /// <summary>
    /// Prunes settled entries from <see cref="_outstandingProviderWork"/> and
    /// reports whether any provider work that may still land a write remains:
    /// this activation's own, or an earlier activation's of the same shard in this
    /// process, which only <see cref="WalAbandonedFlushRegistry"/> remembers
    /// (issue #4699). A reactivated shard knows nothing of its predecessor's
    /// calls, so without the registry its quiesce would report a stable tail
    /// while one of them can still land under the move's copy.
    /// </summary>
    private bool HasOutstandingProviderWork()
    {
        lock (_stateGate)
        {
            _outstandingProviderWork.RemoveAll(static t => t.IsCompleted);
            return _outstandingProviderWork.Count > 0
                || AbandonedWindows()?.LowestUnsettledStart() is not null;
        }
    }

    /// <inheritdoc />
    public Task DeactivateForMoveAsync(CancellationToken cancellationToken)
    {
        EnsureInternalOrigin(LatticeOperation.Admin);
        context.Deactivate(new DeactivationReason(
            DeactivationReasonCode.ApplicationRequested,
            "WAL placement move cutover"));
        return Task.CompletedTask;
    }

    /// <summary>
    /// Test seam that bypasses Orleans activation: configures the grain
    /// for direct instantiation in unit tests without standing up a
    /// silo. Tests pre-load any persisted state into the supplied
    /// <paramref name="provider"/> before calling this method.
    /// <para>
    /// Per-tree <see cref="LatticeOptions"/> overrides are supplied
    /// through the injected <see cref="IOptionsMonitor{TOptions}"/> in
    /// the constructor (configure the substitute monitor to return the
    /// desired <see cref="LatticeOptions"/> for the tree id before
    /// calling this seam) so the grain reads exactly the same surface
    /// it does in production.
    /// </para>
    /// </summary>
    internal async Task InitializeForTestingAsync(
        string treeId,
        int shardIndex,
        IWalStorageProvider provider,
        CancellationToken cancellationToken,
        long placementVersion = 0,
        string? providerKey = null)
    {
        ArgumentNullException.ThrowIfNull(treeId);
        ArgumentNullException.ThrowIfNull(provider);

        _treeId = treeId;
        _shardIndex = shardIndex;
        _provider = provider;
        _placementVersion = placementVersion;
        _providerKey = providerKey ?? _providerKey;
        _storagePressure = StoragePressureRecorder.ForWalProvider(context.ActivationServices, _provider, _providerKey);
        // Mirror OnActivateAsync's metric-tag initialisation so the
        // test seam observes the same (tree, shard) tag attribution
        // on every metric record (including the deactivation hook
        // and the preflight-timeout counter) that the production
        // activation contract provides.
        var metricTreeId = optionsResolver.GetMetricTreeId(_treeId);
        _treeTag = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, metricTreeId);
        _tenantTag = LatticeTenantLabel.ForTree(_treeId);
        _shardTag = new KeyValuePair<string, object?>(LatticeMetrics.TagShard, _shardIndex);
        // Mirror OnActivateAsync's ordering: reconcile any
        // half-committed multi-phase backend state before reading the
        // tail so the test seam exercises the same activation contract
        // production grains use.
        var abandonedEndBeforeRead = UnsettledAbandonedEnd();
        await provider.ReconcileAsync(treeId, shardIndex, cancellationToken).ConfigureAwait(true);
        var highest = await provider.GetHighestOffsetAsync(treeId, shardIndex, cancellationToken).ConfigureAwait(true);
        _nextOffset = RecoveredNextOffsetPastAbandoned(highest, abandonedEndBeforeRead);
        // Epic #5605: everything below the recovered head may have been appended
        // unstamped before this activation, so the watermark restarts just below it.
        _unstampedWatermark = _nextOffset - 1;
        ResetUnstampedKeys(_nextOffset);
        ResetLeafAuthors(_nextOffset);
        ResetReadZonesLocked();
        ResetReadCacheLocked();
        _highestStored = highest;
        InitializeClockFloor();
        // Mirror OnActivateAsync's drain-CTS construction so unit tests
        // see the same activation contract production grains use; the
        // drain-budget tests rely on the CTS being available so every
        // FlushAsync can link its per-flush deadline.
        _drainCts = new CancellationTokenSource();
        _initialized = true;
    }
}
