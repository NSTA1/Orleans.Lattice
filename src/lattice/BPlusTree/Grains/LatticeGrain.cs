using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Orleans.Concurrency;
using Orleans.Configuration;
using Orleans.Lattice.Primitives;
using Orleans.Lattice.Views;
namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Stateless worker that routes requests to the correct <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain"/>
/// based on a stable hash of the key.
/// Key format: <c>{treeId}</c>.
/// </summary>
/// <remarks>
/// <para>
/// <b>Sizing history.</b> <c>MaxLocalWorkers</c> was first set to 32 so the
/// per-silo activation pool can absorb 32 concurrent in-flight calls before any
/// new caller starts queueing on an existing activation's non-reentrancy queue.
/// The Orleans default (<c>Environment.ProcessorCount</c>) is much smaller on
/// modest hosts (e.g. 4 on a 4-vCPU container) which becomes the visible
/// throughput cap on bulk-write fan-out: the U1b ladder probe (raising the
/// upstream ingest flush-concurrency from 8 to 16 on a 4-vCPU container) drove
/// every <c>SetManyAsync</c> caller onto one of just four activations and the
/// resulting 30 s grain-RPC timeouts surfaced as
/// <c>NonReentrancyQueueSize=7 NumRunning=1</c> in the Orleans timeout
/// diagnostic. 32 is enough headroom that doubling the upstream flush-
/// concurrency knob no longer collides on activation count, while still being
/// bounded so a runaway caller cannot expand the pool without limit. Each
/// activation still serialises its own non-reentrant calls; the per-activation
/// caches (<see cref="_treeIdCache"/>, <see cref="_shardMap"/>,
/// <see cref="_cachedShards"/>, <see cref="_cachedRouting"/>,
/// <see cref="_compactionEnsured"/>, <see cref="_monitorEnsured"/>) are
/// activation-scoped and remain safe under multiple parallel activations.
/// </para>
/// <para>
/// <b>Raised from 32 to 256 for single-key throughput (issue #812).</b> Every
/// point call (<c>SetAsync</c>, <c>GetAsync</c>, ...) holds one non-reentrant
/// activation for its whole end-to-end latency, so per-silo point-op
/// concurrency is capped at <see cref="MaxLocalWorkers"/> and, by Little's law,
/// throughput is capped at <c>MaxLocalWorkers / latency</c>. On the ACA
/// two-silo set-point rig (4,000 keys/s offered) the 32-worker pool held 53 of
/// a possible 64 calls in flight at 1,445 keys/s and 36.6 ms mean latency - the
/// pool, not storage, was the bound. At 256 workers the same rig ran 1,721
/// keys/s at 64 shards (+19%), where the bound moved to the per-shard
/// serialisation of point writes on <see cref="IShardRootGrain"/> (almost all
/// of the 258 ms mean latency was queueing in the shard stage, against a 20 ms
/// leaf commit), and 2,735 keys/s at 256 shards (495 of 512 calls in flight),
/// with zero failures in every arm. The read side hit the same wall: on the
/// N=2 get-point rig the silo taking remote shard hops accumulated about
/// 318,853 ms of <c>get.duration</c> per 10 s window - an average of 32 calls
/// always in flight, exactly the old pool size - so with a p50 hop of about
/// 3.3 ms point reads were capped near 10,000 per second per silo by the pool
/// alone. 256 is the value the set-point rig proved safe; it
/// is still a hard bound, so a runaway caller cannot expand the pool without
/// limit.
/// </para>
/// <para>
/// <b>The pool size is a throughput bound, not a correctness mechanism.</b>
/// Nothing in this grain's correctness depends on the pool being large: a
/// call path that could only complete if a second activation were free would
/// deadlock at any size under enough load, so such a path must be fixed where
/// it is (for example by interleaving the re-entrant entry point), never
/// papered over by widening the pool.
/// </para>
/// <para>
/// <b>Cost of the larger pool.</b> Orleans creates stateless-worker activations
/// only on demand - a new one is added only when every existing local
/// activation is busy - and idle ones are collected by the normal activation
/// collector, so a lightly loaded tree still runs one or a handful of
/// activations and pays nothing for the higher cap. Under saturation each
/// activation carries only its lazy routing caches: a reference to the shared
/// <see cref="ShardMap"/>, one grain-reference slot per physical shard in
/// <c>_cachedShards</c> (8 bytes each, so 32 KB at the 4096-shard ceiling), and a
/// few scalars - roughly 256 x (activation overhead + shard slots) per hot tree
/// per silo, a few MB at most. Each new activation also pays one routing
/// resolution (a registry shard-map read for a tree with a persisted map) on its
/// first call, amortised over its lifetime. The only behavioural cost is on the
/// raw <see cref="ILattice.KeysAsync"/>-family enumerators: their
/// <c>MoveNext</c> mis-routing to a sibling worker is load-proportional, so a
/// wider pool can raise their <c>EnumerationAbortedException</c> rate under load;
/// the resumable <c>ScanKeysAsync</c> / <c>ScanEntriesAsync</c> forms recover
/// from it transparently. Per-caller fan-out windows sized at 32
/// (<see cref="BoundedFanOut.DefaultWidth"/> and the tag-index row-removal
/// window) are deliberately left at 32: they bound one caller's burst, and a
/// window below the pool size can never exhaust the pool on its own.
/// </para>
/// <para>
/// <b>The timeout diagnostic quoted above is a censored channel; do not size a
/// queue from it.</b> Orleans emits that clause only for a request already
/// approaching the 30 s response deadline, and the clause describes the
/// <em>emitting</em> request's own wait, so a grain type whose calls queue
/// deeply but which does not itself trip the timeout contributes no rows to it
/// at all. A depth read from it is therefore conditioned on failure and biased
/// towards requests that were not queued; on one real gate run the grain type
/// with the deepest queues in the system contributed zero of the diagnostic's
/// 154 samples, and two independent extractions agreed - consistently and
/// wrongly - that nothing was queueing. It is evidence that <em>this</em>
/// request waited, never evidence about the distribution. For an uncensored
/// per-grain-type depth, enable
/// <see cref="LatticeServiceCollectionExtensions.AddLatticeGrainCallObservation"/>
/// and read <see cref="LatticeMetrics.GrainCallOutstandingDepth"/>, which
/// records at dispatch on every call and requires no timeout to exist.
/// </para>
/// <para>
/// <b>The atomic entry points interleave, and the pool size is not what makes
/// them live.</b> <c>SetManyAtomicAsync</c> (every overload) and
/// <c>SetManyAtomicWhereAsync</c> (every overload) await an
/// <see cref="IAtomicWriteGrain"/> saga for its whole duration, and the saga
/// calls back into <see cref="ILattice"/> on the same tree (routing, and one
/// <c>SetManyAsync</c> per prepare leg). A stateless worker is placed local to
/// its caller, so those inner calls land in this same per-silo pool. Were the
/// entry points non-reentrant, 32 concurrent sagas on one silo would occupy
/// every worker with an outer call waiting on an inner call that has no worker
/// to run on, and the pool would self-deadlock until the response timeout
/// (reproduced deterministically: 31 concurrent sagas complete, 33 hang). They
/// therefore carry <see cref="AlwaysInterleaveAttribute"/> on
/// <see cref="ILattice"/>, so an outer call parked on its saga never holds a
/// worker's turn. Their bodies are pure dispatchers - request-context reads
/// and idempotent lazy service resolution - so interleaving them breaks no
/// per-activation invariant. Resizing the pool moves that cliff; it does not
/// remove it. <c>LatticeAtomicEntryPointInterleaveContractTests</c> fails if
/// any saga-awaiting entry point loses the attribute.
/// </para>
/// </remarks>
[StatelessWorker(maxLocalWorkers: MaxLocalWorkers)]
internal sealed partial class LatticeGrain(
    IGrainContext context,
    IGrainFactory grainFactory,
    IOptionsMonitor<LatticeOptions> optionsMonitor,
    LatticeOptionsResolver optionsResolver,
    IServiceProvider services,
    ILogger<LatticeGrain> logger) : ILattice, ISystemLattice, IReplicationApplyGrain, IGrainBase
{
    /// <summary>
    /// Maximum number of local activations of this stateless worker per silo,
    /// which bounds per-silo concurrency of single-key calls. See the type remarks
    /// for the sizing history and cost.
    /// </summary>
    internal const int MaxLocalWorkers = 256;

    private string? _treeIdCache;
    private string TreeId => _treeIdCache ??= context.GrainId.Key.ToString()!;
    private string? _metricTreeId;
    private string MetricTreeId => _metricTreeId ?? optionsResolver.GetMetricTreeId(TreeId);

    // Per-silo registry read coalescer (issue #3501). Resolved lazily so a
    // directly-constructed grain in a unit test, with no registration, falls
    // back to an uncoalesced fan-out.
    private TxRegistryReadCoalescer? _registryReadCoalescer;
    private bool _registryReadCoalescerResolved;

    private TxRegistryReadCoalescer? RegistryReadCoalescer
    {
        get
        {
            if (!_registryReadCoalescerResolved)
            {
                _registryReadCoalescer = services.GetService(typeof(TxRegistryReadCoalescer)) as TxRegistryReadCoalescer;
                _registryReadCoalescerResolved = true;
            }

            return _registryReadCoalescer;
        }
    }

    // Per-silo history-view catch-up coalescer (issue #6714). Resolved lazily so
    // a directly-constructed grain in a unit test, with no registration, falls
    // back to an uncoalesced barrier.
    private HistoryViewCatchUpCoalescer? _historyViewCatchUpCoalescer;
    private bool _historyViewCatchUpCoalescerResolved;

    private HistoryViewCatchUpCoalescer? HistoryViewCatchUpCoalescer
    {
        get
        {
            if (!_historyViewCatchUpCoalescerResolved)
            {
                _historyViewCatchUpCoalescer = services.GetService(typeof(HistoryViewCatchUpCoalescer)) as HistoryViewCatchUpCoalescer;
                _historyViewCatchUpCoalescerResolved = true;
            }

            return _historyViewCatchUpCoalescer;
        }
    }

    // Lazily-resolved, activation-cached replication merge-mode resolver used
    // by the single-shape-per-replicated-tree write guards. The default core
    // registration returns null for every tree, so single-cluster hosts pay a
    // single service lookup and then take the unrestricted path.
    private ILatticeMergeModeResolver? _replicationModeResolver;
    private bool _replicationModeResolverResolved;

    /// <summary>
    /// Per-activation cached <c>(tag=tree, value=TreeId)</c> KeyValuePair
    /// used as the leading tag on every <c>set.duration</c> /
    /// <c>set.stage.duration</c> / <c>set_many.duration</c> /
    /// <c>set_many.stage.duration</c> / <c>get.duration</c> /
    /// <c>get.stage.duration</c> / <c>get_many.duration</c> /
    /// <c>get_many.stage.duration</c> / <c>exists.duration</c> /
    /// <c>get_with_version.duration</c> Record call.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The pair is invariant for the activation's lifetime
    /// (<c>LatticeMetrics.TagTree</c> is a compile-time constant and
    /// <see cref="TreeId"/> is derived once from the activation's
    /// immutable grain context), so each public-API entry point can
    /// read it as a field instead of re-constructing the KVP on every
    /// call. The KVP itself is a 16-byte value type that already
    /// stack-allocates; the cache primarily removes the per-call
    /// <see cref="TreeId"/> property dispatch + struct construction
    /// from every Record callsite, which adds up to 7+ constructions
    /// per single-key Set/Get call.
    /// </para>
    /// <para>
    /// Initialised behind a <c>bool</c> flag rather than a
    /// <see cref="Nullable{T}"/> wrapper because the BCL's
    /// <c>Histogram.Record</c>
    /// overload set takes the tag by value - wrapping it in a
    /// <see cref="Nullable{T}"/> would force a <c>HasValue</c> check +
    /// a struct copy on every read. The flag-based init is the same
    /// pattern the activation uses for other lazy-cached value-typed
    /// state (see <see cref="_treeIdCache"/> for the reference-typed
    /// equivalent). Safe to lazy-init without a lock under Orleans'
    /// non-reentrant grain scheduling: this activation only ever runs
    /// one turn at a time.
    /// </para>
    /// </remarks>
    private KeyValuePair<string, object?> _stageTagTreeCache;
    private bool _stageTagTreeCached;
    private KeyValuePair<string, object?> StageTagTree
    {
        get
        {
            if (!_stageTagTreeCached)
            {
                _stageTagTreeCache = new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId);
                _stageTagTreeCached = true;
            }
            return _stageTagTreeCache;
        }
    }

    /// <summary>
    /// Per-activation cached <c>(tag=tenant, value=...)</c> KeyValuePair - the
    /// derived owning tenant of <see cref="TreeId"/>, emitted alongside
    /// <see cref="StageTagTree"/> on every public-API duration instrument.
    /// </summary>
    /// <remarks>
    /// Cached with the same flag-based lazy init as <see cref="StageTagTree"/>
    /// and for the same reason: the derivation is invariant for the activation's
    /// lifetime (the tree id is fixed by the immutable grain context), so the
    /// classification runs once per activation instead of once per measurement,
    /// and the busiest read and write entry points pay nothing for the dimension.
    /// </remarks>
    private KeyValuePair<string, object?> _stageTagTenantCache;
    private bool _stageTagTenantCached;
    private KeyValuePair<string, object?> StageTagTenant
    {
        get
        {
            if (!_stageTagTenantCached)
            {
                _stageTagTenantCache = LatticeTenantLabel.ForTree(TreeId);
                _stageTagTenantCached = true;
            }
            return _stageTagTenantCache;
        }
    }

    private LatticeOptions Options => optionsMonitor.Get(TreeId);

    /// <summary>
    /// Enforces the optional <see cref="LatticeOptions.MaxKeyLength"/> /
    /// <see cref="LatticeOptions.MaxValueSizeBytes"/> write-size bounds at the
    /// public write boundary, so a client cannot drive unbounded heap growth by
    /// writing pathologically large keys or values (memory-exhaustion DoS).
    /// No-op when both bounds are unset (the default). Pass <c>null</c> for
    /// <paramref name="value"/> on a key-only check.
    /// </summary>
    private void ValidateWriteSize(string key, byte[]? value)
    {
        var options = Options;
        if (options.MaxKeyLength is { } maxKeyLength && key.Length > maxKeyLength)
        {
            throw new ArgumentException(
                $"Key length {key.Length} exceeds the configured LatticeOptions.MaxKeyLength of {maxKeyLength}.",
                nameof(key));
        }
        if (value is not null
            && options.MaxValueSizeBytes is { } maxValueSizeBytes
            && value.Length > maxValueSizeBytes)
        {
            throw new ArgumentException(
                $"Value size {value.Length} bytes exceeds the configured LatticeOptions.MaxValueSizeBytes of {maxValueSizeBytes}.",
                nameof(value));
        }
    }

    /// <summary>
    /// Applies <see cref="ValidateWriteSize"/> to every entry of a batched
    /// write. No-op (and no enumeration) when both bounds are unset. A
    /// <c>null</c> key is left to the downstream argument validation.
    /// </summary>
    private void ValidateEntriesWriteSize(List<KeyValuePair<string, byte[]>> entries)
    {
        var options = Options;
        if (options.MaxKeyLength is null && options.MaxValueSizeBytes is null)
        {
            return;
        }

        foreach (var entry in entries)
        {
            if (entry.Key is not null)
                ValidateWriteSize(entry.Key, entry.Value);
        }
    }

    // --- Per-tree admission control (opt-in, fail-open) --------------------
    //
    // Activation-cached snapshot of this tree's aggregate live-key count and
    // estimated-byte footprint, refreshed by a coalesced background call to the
    // single per-tree storage-usage aggregator (ILatticeStorageUsage) at most
    // once per StorageUsageCacheTtl. The aggregate is the same cached,
    // eventually-consistent figure the storage gauges report - never a per-write
    // fan-out - so the cap is best-effort/approximate and enforcement fails open
    // (never rejects) until the first sample lands after activation.
    private long _admLiveKeys;
    private long _admEstimatedBytes;
    private bool _admHasSample;

    // The last sample taken from a complete (non-partial) report, held so a
    // partial report can only raise the enforced figure (issue #6017).
    private long _admCompleteLiveKeys;
    private long _admCompleteEstimatedBytes;
    private bool _admHasCompleteSample;
    private DateTimeOffset _admSampledAt;
    private bool _admRefreshInFlight;

    /// <summary>
    /// Enforces the optional per-tree admission caps
    /// (<see cref="LatticeOptions.MaxLiveKeys"/> /
    /// <see cref="LatticeOptions.MaxEstimatedBytes"/>) and evaluates the
    /// non-enforcing advisory ceilings
    /// (<see cref="LatticeOptions.AdmissionAdvisoryLiveKeys"/> /
    /// <see cref="LatticeOptions.AdmissionAdvisoryBytes"/>) at the public write
    /// boundary. Strictly opt-in: a no-op (and zero grain hops) when all four
    /// options are unset, which is the default. Replication / atomic-write-saga
    /// apply paths bypass enforcement (they re-enter under a foreign origin or
    /// prepared scope), exactly like the single-shape write guard. Compares the
    /// cached per-tree aggregate - not a per-write fan-out - so the cap is
    /// best-effort and fails open until the first sample lands. Throws
    /// <see cref="LatticeQuotaExceededException"/> when an enforcing cap is
    /// reached; advisory ceilings only increment the dry-run
    /// <c>would_reject</c> counter and never reject.
    /// </summary>
    private void EnforceAdmissionControl()
    {
        // Foreign-origin (replication) and prepared (atomic-write saga) applies
        // bypass admission control, mirroring ThrowIfLwwWriteToCrdtReplicatedTree.
        if (LatticeOriginContext.Current is not null)
        {
            return;
        }
        if (LatticePreparedContext.Current)
        {
            return;
        }

        var options = Options;
        var maxKeys = options.MaxLiveKeys;
        var maxBytes = options.MaxEstimatedBytes;
        var advisoryKeys = options.AdmissionAdvisoryLiveKeys;
        var advisoryBytes = options.AdmissionAdvisoryBytes;

        // Fully unbounded (the default): pay nothing, take no grain hop.
        if (maxKeys is null && maxBytes is null && advisoryKeys is null && advisoryBytes is null)
        {
            return;
        }

        MaybeRefreshAdmissionSample(options.StorageUsageCacheTtl);

        // Fail open until the first aggregate sample lands after activation.
        if (!_admHasSample)
        {
            return;
        }

        var liveKeys = _admLiveKeys;
        var estimatedBytes = _admEstimatedBytes;

        // Advisory dry-run: count writes that a candidate cap WOULD reject,
        // without rejecting anything.
        if (advisoryKeys is { } advK && liveKeys >= advK)
        {
            LatticeMetrics.AdmissionWouldReject.Add(1, StageTagTree, LatticeMetrics.DimensionKeys, StageTagTenant);
        }
        if (advisoryBytes is { } advB && estimatedBytes >= advB)
        {
            LatticeMetrics.AdmissionWouldReject.Add(1, StageTagTree, LatticeMetrics.DimensionBytes, StageTagTenant);
        }

        // Enforcing caps: reject at-or-over the ceiling.
        if (maxKeys is { } capKeys && liveKeys >= capKeys)
        {
            LatticeMetrics.AdmissionRejected.Add(1, StageTagTree, LatticeMetrics.DimensionKeys, StageTagTenant);
            throw new LatticeQuotaExceededException(
                $"Write to tree '{TreeId}' rejected: live key count {liveKeys} has reached the configured LatticeOptions.MaxLiveKeys cap of {capKeys}.",
                TreeId, LatticeQuotaExceededException.KeysDimension, liveKeys, capKeys);
        }
        if (maxBytes is { } capBytes && estimatedBytes >= capBytes)
        {
            LatticeMetrics.AdmissionRejected.Add(1, StageTagTree, LatticeMetrics.DimensionBytes, StageTagTenant);
            throw new LatticeQuotaExceededException(
                $"Write to tree '{TreeId}' rejected: estimated footprint {estimatedBytes} bytes has reached the configured LatticeOptions.MaxEstimatedBytes cap of {capBytes} bytes.",
                TreeId, LatticeQuotaExceededException.BytesDimension, estimatedBytes, capBytes);
        }
    }

    /// <summary>
    /// Kicks a coalesced, fire-and-forget refresh of the activation-cached
    /// admission aggregate when the current sample is missing or older than
    /// <paramref name="cacheTtl"/>. Never blocks the write path: the in-flight
    /// write decides on the last-known sample; the refreshed value is used by
    /// subsequent writes. At most one refresh is outstanding at a time.
    /// </summary>
    private void MaybeRefreshAdmissionSample(TimeSpan cacheTtl)
    {
        if (_admRefreshInFlight)
        {
            return;
        }
        var now = DateTimeOffset.UtcNow;
        if (_admHasSample && cacheTtl > TimeSpan.Zero && (now - _admSampledAt) < cacheTtl)
        {
            return;
        }
        _admRefreshInFlight = true;
        _ = RefreshAdmissionSampleAsync();
    }

    private async Task RefreshAdmissionSampleAsync()
    {
        try
        {
            var report = await grainFactory
                .GetGrain<ILatticeStorageUsage>(TreeId)
                .GetReportAsync(forceRefresh: false, CancellationToken.None);
            if (!report.Partial)
            {
                _admCompleteLiveKeys = report.LiveKeys;
                _admCompleteEstimatedBytes = report.TotalBytes;
                _admHasCompleteSample = true;
                _admLiveKeys = report.LiveKeys;
                _admEstimatedBytes = report.TotalBytes;
            }
            else if (_admHasCompleteSample)
            {
                // A partial report is a lower bound: a surface that did not
                // answer contributes nothing to it (issue #6017). Taking it alone
                // could lower the figure the caps compare against and admit
                // writes past them, so against the last complete sample each
                // figure is the larger of the two: never lower than the complete
                // reading, and still following growth the lower bound shows.
                _admLiveKeys = Math.Max(_admCompleteLiveKeys, report.LiveKeys);
                _admEstimatedBytes = Math.Max(_admCompleteEstimatedBytes, report.TotalBytes);
            }
            else
            {
                // No complete sample yet: the partial report is the best figure
                // available. Only a complete sample is held across a partial
                // report, so a tree that reports partial every time still tracks
                // its partial figures rather than freezing at the first one.
                _admLiveKeys = report.LiveKeys;
                _admEstimatedBytes = report.TotalBytes;
            }

            _admHasSample = true;
            _admSampledAt = DateTimeOffset.UtcNow;
        }
        catch
        {
            // Fail open: retain the last-known sample (if any). A transient
            // aggregator fault must never block or fail a write.
        }
        finally
        {
            _admRefreshInFlight = false;
        }
    }

    private bool _compactionEnsured;
    private bool _compactionEnsureInFlight;
    private bool _monitorEnsured;
    private bool _healingEnsured;

    /// <summary>
    /// Sticky per-activation memo that the tree carries a catalogue registration.
    /// Only the positive answer is cached: a tree that exists cannot become
    /// unregistered while this activation keeps serving mutations for it, whereas a
    /// negative must stay re-checkable because the very next write creates it.
    /// </summary>
    private bool _registrationObserved;

    /// <summary>
    /// Whether the tree carries a catalogue registration, answered without routing
    /// into (and therefore without provisioning) the shard roots.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The options resolver seeds a registration for any tree that has none the
    /// first time a shard root resolves its capacities, so simply routing a verb
    /// into the tree durably creates it. A verb documented to be a no-op on an
    /// unknown tree therefore has to answer from the catalogue instead of from the
    /// data path.
    /// </para>
    /// <para>
    /// This is deliberately an ungated read of the registry rather than
    /// <see cref="TreeExistsAsync"/>: every caller is past its own operation's
    /// authorization gate by the time it asks, so the answer discloses nothing the
    /// caller was not already entitled to observe - whereas the gated verb reports
    /// a denial as absence, which would silently turn a refused delete into a
    /// no-op-shaped success.
    /// </para>
    /// </remarks>
    private async ValueTask<bool> IsTreeRegisteredAsync()
    {
        if (_registrationObserved)
        {
            return true;
        }

        var registry = grainFactory.GetLatticeRegistry();
        if (!await registry.ExistsAsync(TreeId))
        {
            return false;
        }

        _registrationObserved = true;
        return true;
    }

    /// <summary>
    /// Drops the sticky registration memo, so the next delete re-reads the
    /// catalogue. Called by the tree-lifecycle verbs that retire the row.
    /// </summary>
    private void InvalidateRegistrationMemo() => _registrationObserved = false;

    private string? _physicalTreeId;
    private ShardMap? _shardMap;
    // Per-activation array-keyed cache of resolved IShardRootGrain references
    // indexed by physical shard index. Replaces the cycle-8 single-slot LRU
    // (cycle 11): the array form removes thrashing under multi-shard fanout
    // (SetManyAsync, KeysAsync, EntriesAsync, DeleteRangeAsync) where
    // consecutive GetGrain calls alternate between distinct shards. Allocated
    // lazily on the first slow-path miss once _shardMap is set, sized to
    // cover the largest physical shard index in the active map. Both
    // invalidation hooks below null this field; the next slow-path call
    // re-allocates against the fresh map.
    private IShardRootGrain?[]? _cachedShards;
    // The physical tree whose shard references _cachedShards holds - always the
    // physical tree of the published routing. A reference is reused only for a
    // caller addressing that same tree (shard grain ids are `{physical}/{index}`,
    // so an index alone does not identify a shard across an alias swap).
    private string? _cachedShardsTreeId;
    // Bumped by every routing invalidation, so a resolve that started before an
    // invalidation never republishes the routing that invalidation discarded.
    private long _routingEpoch;
    // Per-activation cached RoutingInfo. Populated by GetRoutingSlowAsync once
    // both _physicalTreeId and _shardMap are resolved; nulled by both
    // invalidation hooks alongside the rest of the routing state. Caching the
    // record itself (rather than re-allocating on every GetRoutingAsync call)
    // is what lets GetRoutingAsync degenerate to a non-async sync-fast-path
    // method, followed by synchronous GetShardGrain on the
    // shard-cache hit path. Combined: no async state-machine box and no
    // RoutingInfo allocation on the steady-state read/write fast path.
    private RoutingInfo? _cachedRouting;
    // Physical copies this activation has read as receive-open, with each one's
    // minimum admission epoch (issue #4593). A restored copy only moves from
    // closed to open and its epoch is fixed once open, so an open copy's status
    // is cached and a closed one is always re-read. Consulted only under
    // ReplicationApplyScope.
    private Dictionary<string, long>? _receiveOpenCopies;
    private readonly PublishEventsGate _eventsGate = new();

    /// <summary>
    /// Wall-clock budget for the stale-routing retry loops on the public
    /// <see cref="ILattice"/> write surface and replication apply, and the
    /// ceiling on the read paths' shorter budget
    /// (<see cref="StaleRoutingReadRetryBudget"/>).
    /// A single <see cref="StaleShardRoutingException"/> /
    /// <see cref="StaleTreeRoutingException"/> retry is insufficient because
    /// (a) under cascading mid-saga topology changes (e.g. a 4-to-8 reshard
    /// with adaptive shard splits in flight), multiple sequential ShardMap
    /// swaps can land between the initial fetch and the retry; and
    /// (b) during an adaptive shard split the source enters Reject phase one
    /// RPC before the registry's <c>ShardMap</c> is flipped (see
    /// <c>TreeShardSplitGrain.SwapAsync</c>), so a reader landing in that
    /// window observes one or more stale-routing throws against the
    /// pre-flip map before the post-flip map becomes visible. The wall-clock
    /// budget here mirrors the saga's own per-shard retry pattern in
    /// <c>AtomicWriteGrain.MarkOneShardAsync</c> and
    /// <c>AtomicWriteGrain.CaptureShardAsync</c>: bounded by wall clock
    /// rather than attempt count so any reasonable storm can drain, but
    /// still terminates with the original stale-routing throw when the
    /// topology never quiesces within the budget.
    /// </summary>
    private static readonly TimeSpan StaleRoutingWriteRetryBudget = TimeSpan.FromSeconds(60);

    private TimeSpan? _staleRoutingReadRetryBudget;

    /// <summary>
    /// Wall-clock budget for the stale-routing retry loops on the point and
    /// multi-key read paths (<see cref="GetAsync"/>, <c>GetWithVersionAsync</c>,
    /// <see cref="ExistsAsync"/>, <see cref="GetManyAsync"/>): five sixths of
    /// this silo's response timeout, capped at
    /// <see cref="StaleRoutingWriteRetryBudget"/>, so a read that cannot make
    /// progress surfaces the typed stale-routing fault before its caller's
    /// request times out (issue #4545). See <see cref="StaleRoutingReadRetry"/>.
    /// Resolved once per activation.
    /// </summary>
    private TimeSpan StaleRoutingReadRetryBudget =>
        _staleRoutingReadRetryBudget ??= StaleRoutingReadRetry.Budget(
            services.GetService<IOptions<SiloMessagingOptions>>()?.Value.ResponseTimeout
                ?? new SiloMessagingOptions().ResponseTimeout,
            StaleRoutingWriteRetryBudget);

    /// <summary>The time one scan or count may wait for committed values that are still on their way (issue #7117).</summary>
    private MissingValueWait NewMissingValueWait() =>
        new(TimeSpan.FromTicks(Math.Min(LatticeMissingValueContext.MaxWait.Ticks, StaleRoutingReadRetryBudget.Ticks)), TreeId, logger);

    /// <summary>
    /// Paces stale-routing retry number <paramref name="retry"/> of one read
    /// (issue #4545): no wait for the first few, then a doubling wait capped at
    /// <see cref="StaleRoutingReadRetry.MaxBackoff"/>, so a signal that persists
    /// is not retried in a tight loop of registry and shard calls.
    /// </summary>
    private static ValueTask PaceStaleRoutingReadRetryAsync(int retry, CancellationToken cancellationToken)
    {
        var delay = StaleRoutingReadRetry.Backoff(retry);
        return delay == TimeSpan.Zero
            ? ValueTask.CompletedTask
            : new ValueTask(Task.Delay(delay, cancellationToken));
    }

    /// <summary>
    /// Rejects any public <see cref="ILattice"/> call targeting a reserved
    /// system-tree name (any id starting with
    /// <see cref="LatticeConstants.SystemTreePrefix"/>, which includes the
    /// registry tree and the replog prefix). Internal library code that
    /// legitimately addresses system trees resolves
    /// <see cref="ISystemLattice"/> instead and bypasses this guard via
    /// explicit interface implementation.
    /// <para>
    /// The dogfooded <see cref="LatticeConstants.SystemDataTreePrefix"/>
    /// (<c>sys-</c>) system-data namespace is deliberately <b>not</b>
    /// rejected here: those are real user-facing trees that first-party
    /// add-ons read and write through this same surface (often under a
    /// user identity, e.g. membership / backup admin operations), and
    /// operators legitimately <em>read</em> them through the State API, so a
    /// blanket per-operation reject would break them. User-origin
    /// <em>creation</em> of a <c>sys-</c> tree is instead gated on the
    /// data-mutation surface only, via
    /// <see cref="ThrowIfUserOriginSystemDataTree"/>.
    /// </para>
    /// </summary>
    private void ThrowIfSystemTree() => ThrowIfSystemTree(TreeId);

    /// <summary>
    /// The system-tree rejection the public <see cref="ILattice"/> surface applies,
    /// for a caller that reads a tree's coordinator directly instead of through a
    /// <see cref="LatticeGrain"/> verb and must still reject a system tree exactly
    /// as that verb would.
    /// </summary>
    /// <param name="treeId">The tree id the read addresses.</param>
    /// <exception cref="LatticeReservedTreeNamespaceException"><paramref name="treeId"/> is a system tree.</exception>
    internal static void ThrowIfSystemTree(string treeId)
    {
        if (treeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
            throw new LatticeReservedTreeNamespaceException(
                treeId,
                $"Tree ID '{treeId}' is reserved for internal Lattice system trees and cannot be addressed via the public ILattice surface. Choose a tree name that does not start with '{LatticeConstants.SystemTreePrefix}'.");
    }

    /// <summary>
    /// Rejects user-origin creation or mutation of a tree in a reserved
    /// data-plane namespace: the
    /// <see cref="LatticeConstants.SystemDataTreePrefix"/> (<c>sys-</c>)
    /// system-data namespace, the <see cref="LatticeTenantTrees.SegmentPrefix"/>
    /// (<c>t/</c>) structural tenant namespace, and the all-trees authorization
    /// sentinel (<c>"*"</c>). Called only from the public data-mutation
    /// surface (writes, deletes, CRDT apply, bulk load) - never from reads -
    /// because a write is the operation that materialises (creates) a tree,
    /// and blocking it stops a user accidentally seeding a tree that collides
    /// with the dogfooded system-data trees (auth <c>sys-auth-*</c>, backup
    /// <c>sys-backup-*</c>, membership <c>sys-membership-*</c>) or with the
    /// reserved tenant namespace.
    /// <para>
    /// Each check is suppressed inside a
    /// <see cref="LatticeAccessGateContext.EnterSystemOrigin"/> scope, so the
    /// first-party add-ons that legitimately create and mutate their own
    /// <c>sys-</c> trees, and the tenancy layer that composes <c>t/</c> ids
    /// internally, are unaffected. Reads are never gated (an operator may
    /// inspect a <c>sys-</c> tree through the State API, and a first-party
    /// add-on may read its own trees under a user identity), which is why this
    /// is deliberately not enforced at the registry self-registration choke
    /// point where reads and writes are indistinguishable.
    /// </para>
    /// </summary>
    private void ThrowIfUserOriginSystemDataTree()
    {
        if (TreeId.StartsWith(LatticeConstants.SystemDataTreePrefix, StringComparison.Ordinal)
            && !LatticeAccessGateContext.IsSystemOrigin)
            throw new LatticeReservedTreeNamespaceException(
                TreeId,
                $"Tree ID '{TreeId}' is reserved: names starting with '{LatticeConstants.SystemDataTreePrefix}' " +
                "are reserved for internal Lattice system-data trees (identity, authorization, backup, and " +
                "membership add-ons) and cannot be created via the public ILattice surface. Choose a tree name " +
                "that does not start with the 'sys-' namespace.");

        // Reserve the structural tenant namespace ("t/") as a third guarded
        // namespace alongside "_lattice_" and "sys-". A tenant's trees are named
        // t/{tenantId}/{name} and are composed internally by the Lattice tenancy
        // layer; a user never names one directly, so a direct user-origin write
        // to a t/-prefixed id is refused here. Suppressed under system-origin so
        // the tenancy layer's composed routing is unaffected, exactly as the
        // sys- guard above. LatticeTenantTrees.SegmentPrefix is the single source
        // of the reserved prefix, so all data-mutation call sites cover it
        // uniformly.
        //
        // The one user-origin id that IS legitimate here is the tenancy layer's
        // own composition: an external facade scopes a caller's unqualified name
        // into t/{activeTenant}/{name} through ITenantContextResolver and then
        // writes it under the caller's identity, so the write arrives user-origin
        // by design (system-origin would skip the access gate and drop per-subject
        // authorization for every tenant write). Admitting an id the ambient
        // active tenant owns keeps the guard's purpose - a user may not name a
        // reserved or foreign namespace - while letting a tenant write its own
        // trees. The active tenant is an assertion already re-validated against
        // the caller's membership by the tenancy layer's resolver before it can
        // compose anything, and the tenant gate independently authorizes the
        // access, so this admits nothing the caller could not already reach.
        // With tenancy off there is never an ambient active tenant, so this is a
        // no-op and the namespace stays wholly uncreatable.
        //
        // A well-formed id owned by ANOTHER tenant than the active one is a
        // cross-tenant crossing, not a namespace misuse (issue #6386): the tenant
        // gate admits it exactly when the owner issued an Active delegated grant
        // carrying Write to the active tenant. It is therefore handed to the
        // access gate that runs after this guard, but only when that gate will
        // actually decide it (tenancy marker registered, real gate, not bypassed);
        // otherwise nothing downstream would refuse it, so it is denied here,
        // fail-closed, as an authorization failure. The same rule is applied by
        // LatticeTreeAdmin.ThrowIfReserved, so administration and the data plane
        // agree on which t/ ids reach the gate.
        if (LatticeTenantTrees.IsTenantScoped(TreeId)
            && !LatticeAccessGateContext.IsSystemOrigin
            && !IsOwnedByActiveTenant(TreeId))
        {
            if (LatticeTenantCrossingGuard.IsCrossing(TreeId))
            {
                if (!AccessGateDecidesTenantCrossing)
                    throw LatticeTenantCrossingGuard.CreateUndecidableCrossingDenial(TreeId, LatticeOperation.Write);
            }
            else
            {
                throw new LatticeReservedTreeNamespaceException(
                    TreeId,
                    $"Tree ID '{TreeId}' is reserved: names starting with '{LatticeTenantTrees.SegmentPrefix}' " +
                    "are reserved for the structural tenant namespace and are composed internally by the Lattice " +
                    "tenancy layer; they cannot be created via the public ILattice surface. Address a tenant tree " +
                    "by its unqualified name instead.");
            }
        }

        // Reserve the all-trees authorization sentinel ("*") as a non-creatable
        // tree id. The authorization decision engine promotes "*" into a
        // cluster-wide, all-trees grant tier (LatticeAuthOptions.AllTreesGrantsEnabled),
        // so a real application tree literally named "*" must never exist, or it
        // would be governed by every cluster-wide rule and collide with the
        // sentinel. Rejected on the same user-origin data-mutation surface as the
        // sys- guard above; the literal is kept local so the core takes no
        // dependency on the auth package (mirrors
        // Orleans.Lattice.Auth LatticeScope.ClusterWideTreeId).
        if (string.Equals(TreeId, ClusterWideAuthSentinelTreeId, StringComparison.Ordinal)
            && !LatticeAccessGateContext.IsSystemOrigin)
            throw new LatticeReservedTreeNamespaceException(
                TreeId,
                $"Tree ID '{ClusterWideAuthSentinelTreeId}' is reserved as the all-trees authorization sentinel " +
                "and cannot be created via the public ILattice surface. Choose a different tree name.");

        // Reserve the tenant-wide authorization sentinel (t/{tenant}/*) the same
        // way. A tenant-wide rule is keyed by that id and stands for every tree the
        // tenant owns, so a real tenant tree whose id ends in "/*" must never
        // exist. Only an active tenant's own composed id, or a crossing the tenant
        // gate decides, can reach here (the t/ guard above refuses every other t/
        // id), so with tenancy off this is a no-op. The literal mirrors
        // Orleans.Lattice.Auth LatticeScope.TenantWide.
        if (TreeId.EndsWith(TenantWideAuthSentinelSuffix, StringComparison.Ordinal)
            && LatticeTenantTrees.IsTenantScoped(TreeId)
            && !LatticeAccessGateContext.IsSystemOrigin)
            throw new LatticeReservedTreeNamespaceException(
                TreeId,
                $"Tree ID '{TreeId}' is reserved: a tenant tree id ending in '{TenantWideAuthSentinelSuffix}' is the " +
                "tenant-wide authorization sentinel and cannot be created via the public ILattice surface. Choose a " +
                "different tree name.");
    }

    /// <summary>
    /// Returns <c>true</c> when <paramref name="treeId"/> is a well-formed
    /// tenant-scoped id whose owning tenant is the ambient active tenant, i.e.
    /// the id the tenancy layer composes for a caller operating as that tenant.
    /// </summary>
    /// <remarks>
    /// The active tenant is a caller-supplied assertion, but it is re-validated
    /// against the caller's own membership by the tenancy layer's
    /// <c>ITenantContextResolver</c> before it can scope a name, so a caller can
    /// only ever present an id under a tenant it may act as. With no tenancy
    /// add-on registered the ambient active tenant is never set, so this is
    /// always <c>false</c> and the <c>t/</c> namespace remains wholly
    /// uncreatable through the public surface.
    /// </remarks>
    private static bool IsOwnedByActiveTenant(string treeId)
    {
        if (LatticeActiveTenantContext.Current is not { Value: not null } activeTenant)
        {
            return false;
        }

        var owner = LatticeTenantTrees.GetOwner(treeId);
        return owner.IsTenantOwned && owner.Tenant.Equals(activeTenant);
    }

    /// <summary>
    /// The all-trees authorization sentinel tree id (<c>"*"</c>), reserved so it
    /// can never name a real application tree. Kept as a local literal to avoid a
    /// core dependency on the authorization package; mirrors
    /// <c>Orleans.Lattice.Auth.LatticeScope.ClusterWideTreeId</c>.
    /// </summary>
    private const string ClusterWideAuthSentinelTreeId = "*";

    /// <summary>
    /// The suffix (<c>/*</c>) of the tenant-wide authorization sentinel tree id
    /// <c>t/{tenant}/*</c>, reserved so no real tenant tree can carry it. Kept as a
    /// local literal for the same reason as <see cref="ClusterWideAuthSentinelTreeId"/>;
    /// mirrors <c>Orleans.Lattice.Auth.LatticeScope.TenantWide</c>.
    /// </summary>
    private const string TenantWideAuthSentinelSuffix = "/*";

    /// <summary>
    /// Resolves the declared replication <see cref="LatticeMergeMode"/> for
    /// this grain's tree via the DI-registered
    /// <see cref="ILatticeMergeModeResolver"/>, or <c>null</c> when the tree is
    /// not replicated. The default core resolver returns <c>null</c> for every
    /// tree, so single-cluster hosts always take the unrestricted path. The
    /// resolver reference is cached for the activation and its own per-tree
    /// cache makes each call an allocation-free O(1) dictionary read.
    /// </summary>
    private LatticeMergeMode? ResolveDeclaredReplicationMode()
    {
        if (!_replicationModeResolverResolved)
        {
            _replicationModeResolver = services.GetService<ILatticeMergeModeResolver>();
            _replicationModeResolverResolved = true;
        }
        return _replicationModeResolver?.Resolve(TreeId);
    }

    /// <summary>
    /// Maps a typed CRDT <see cref="LatticeMergeMode"/> to the
    /// <see cref="ILattice"/> accessor that authors it, for use in the
    /// single-shape guard's diagnostic messages.
    /// </summary>
    private static string CrdtAccessorHint(LatticeMergeMode mode) => mode switch
    {
        LatticeMergeMode.OrSet => "OrSet(key)",
        LatticeMergeMode.PnCounter => "PnCounter(key)",
        LatticeMergeMode.OrFlag => "OrFlag(key)",
        LatticeMergeMode.RwFlag => "RwFlag(key)",
        LatticeMergeMode.RwSet => "RwSet(key)",
        LatticeMergeMode.VersionVector => "VersionVector(key)",
        LatticeMergeMode.MvRegister => "MvRegister<T>(key)",
        LatticeMergeMode.OrMap => "OrMap<TKey, TValue>(key)",
        LatticeMergeMode.Sequence => "Sequence<T>(key)",
        LatticeMergeMode.GSet => "GSet(key)",
        _ => "the matching CRDT accessor",
    };

    /// <summary>
    /// Guards the plain last-writer-wins write surface (<c>SetAsync</c>,
    /// <c>SetManyAsync</c>, <c>SetManyAtomicAsync</c>, <c>SetIfVersionAsync</c>,
    /// <c>GetOrSetAsync</c>, <c>DeleteAsync</c>, <c>DeleteRangeAsync</c>,
    /// <c>BulkLoadAsync</c>). A tree declared for replication as a typed CRDT
    /// mode is single-shape: a plain value/tombstone write to it would ship
    /// bytes the receiver cannot decode under the declared shape, faulting the
    /// apply and parking the entry on the peer's dead-letter queue. Rejects the
    /// write with <see cref="LatticeReplicationModeMismatchException"/> before
    /// it commits. No-op for non-replicated trees, for trees declared
    /// <see cref="LatticeMergeMode.LwwRegister"/>, and for replication applies
    /// (which re-enter this seam under a foreign origin scope).
    /// </summary>
    private void ThrowIfLwwWriteToCrdtReplicatedTree()
    {
        // Replication applies re-enter this public write surface under a foreign
        // origin scope (see ReplicationApplier); they carry the declared shape by
        // construction and must never be gated. Only locally-authored writes,
        // which leave the ambient origin context unset, are subject to the guard.
        if (LatticeOriginContext.Current is not null)
            return;
        // Atomic-write-saga commits re-enter SetManyAsync under a prepare scope to
        // flush an already-validated batch (a plain-LWW SetManyAtomicAsync that
        // passed this guard at its own entry point, or a staged CRDT write whose
        // shape is fixed by construction). Those internal flushes are not direct
        // user writes and must not be re-gated.
        if (LatticePreparedContext.Current)
            return;
        var declared = ResolveDeclaredReplicationMode();
        if (declared is { } mode && mode != LatticeMergeMode.LwwRegister)
            throw new LatticeReplicationModeMismatchException(
                $"Tree '{TreeId}' is declared for replication as '{mode}', a typed CRDT mode. A "
                + "replicated tree is single-shape: every value must be authored through the matching "
                + $"CRDT accessor (for example ILattice.{CrdtAccessorHint(mode)}). Plain last-writer-wins "
                + "writes (SetAsync, SetManyAsync, SetManyAtomicAsync, SetIfVersionAsync, GetOrSetAsync, "
                + "DeleteAsync, DeleteRangeAsync, BulkLoadAsync) are rejected because they would ship bytes "
                + "the receiver cannot decode under the declared shape. Use the CRDT accessor, or declare "
                + "the tree as LwwRegister if it holds plain values. See "
                + "docs/lattice.replication/replication-modes.md.",
                TreeId, mode, LatticeMergeMode.LwwRegister);
    }

    /// <summary>
    /// Guards the CRDT accessor write path (<c>ApplyCrdtDeltaAsync</c>). A tree
    /// declared for replication may only be written under its declared mode.
    /// Rejects a CRDT write whose <paramref name="mode"/> differs from the
    /// declared mode - whether the tree is declared as a different CRDT mode or
    /// as <see cref="LatticeMergeMode.LwwRegister"/> - with
    /// <see cref="LatticeReplicationModeMismatchException"/>. No-op for
    /// non-replicated trees, when the declared mode equals the write mode, and
    /// for replication applies (which re-enter this seam under a foreign origin
    /// scope carrying the shipped entry's mode, and so are never gated).
    /// </summary>
    private void ThrowIfCrdtWriteViolatesReplicationMode(LatticeMergeMode mode)
    {
        // The receiver's CRDT apply path (ReplicationApplier) forwards deltas
        // through this same public seam wrapped in a foreign origin scope, using
        // the shipped entry's mode rather than the local declared mode. Those
        // applies must not be gated; only locally-authored writes, which leave
        // the ambient origin context unset, are subject to the guard.
        if (LatticeOriginContext.Current is not null)
            return;
        // Atomic-write-saga commits re-enter this seam under a prepare scope to
        // flush an already-shape-fixed staged CRDT write; those internal flushes
        // are not direct user writes and must not be re-gated.
        if (LatticePreparedContext.Current)
            return;
        var declared = ResolveDeclaredReplicationMode();
        if (declared is { } d && d != mode)
            throw new LatticeReplicationModeMismatchException(
                $"Tree '{TreeId}' is declared for replication as '{d}', but this write uses '{mode}'. A "
                + "replicated tree is single-shape: every value must be authored under the declared mode. "
                + (d == LatticeMergeMode.LwwRegister
                    ? "This tree replicates plain last-writer-wins values; author them with SetAsync instead of a CRDT accessor. "
                    : $"Author values with the matching accessor (ILattice.{CrdtAccessorHint(d)}). ")
                + "See docs/lattice.replication/replication-modes.md.",
                TreeId, d, mode);
    }


    /// <summary>
    /// Rejects a direct public <see cref="ILattice"/> <em>write</em> to a
    /// materialised-view tree (any id starting with
    /// <see cref="LatticeConstants.ViewTreePrefix"/>) that does not originate from
    /// the view maintainer. A view tree is derived state owned by its maintainer;
    /// a direct user write would corrupt the view's drift digest and trigger a
    /// spurious rebuild, so only writes carrying the maintainer's view-write
    /// capability (<see cref="ViewWriteContext"/>) are admitted. Direct user
    /// <em>reads</em> are rejected separately by
    /// <see cref="ThrowIfProtectedViewRead"/>, and the replication apply path
    /// (<see cref="IReplicationApplyGrain"/>) bypasses it via explicit interface
    /// implementation so a ShipView consumer still receives its replicated view
    /// tree.
    /// </summary>
    private void ThrowIfProtectedView()
    {
        if (LatticeViewTrees.IsViewTree(TreeId)
            && !ViewWriteContext.IsAuthorised)
            throw new InvalidOperationException(
                $"Tree ID '{TreeId}' is a materialised view and is read-only through the public ILattice surface. A view's contents are maintained from its source tree; write to the source instead. Choose a tree name that does not start with '{LatticeConstants.ViewTreePrefix}' for directly-writable trees.");
    }

    /// <summary>
    /// Rejects a direct public <see cref="ILattice"/> <em>content read</em>
    /// (<c>GetAsync</c>, <c>GetWithVersionAsync</c>, <c>ExistsAsync</c>,
    /// <c>GetManyAsync</c>, <c>CountAsync</c>, <c>CountPerShardAsync</c>,
    /// <c>KeysAsync</c>, <c>EntriesAsync</c>, and their predicate variants) of a
    /// materialised-view tree (any id starting with
    /// <see cref="LatticeConstants.ViewTreePrefix"/>) that does not originate from
    /// an authorised view scope. A shadow-swap rebuild can swap the active
    /// view-tree generation underneath a fixed <c>view-{name}</c> bind, so a raw
    /// read may observe a stale or empty generation; callers must read through an
    /// <see cref="ILatticeView"/> handle (resolved via
    /// <c>ILatticeViewFactory.GetAsync</c> or <c>ILatticeViewFactory.Create</c>),
    /// which resolves the active generation and opens a
    /// <see cref="ViewReadContext"/> scope. The maintainer's own view-tree reads
    /// run under either that read scope or its <see cref="ViewWriteContext"/> write
    /// scope, so both are admitted. Structural reads (projection digests used by
    /// replication anti-entropy) and the replication apply path are not affected by
    /// this guard.
    /// </summary>
    private void ThrowIfProtectedViewRead()
    {
        if (LatticeViewTrees.IsViewTree(TreeId)
            && !ViewWriteContext.IsAuthorised
            && !ViewReadContext.IsAuthorised)
            throw new InvalidOperationException(
                $"Tree ID '{TreeId}' is a materialised view and cannot be read directly through the public ILattice surface; a rebuild can swap the active view-tree generation underneath a raw bind, so a direct read may observe a stale or empty generation. Resolve an ILatticeView handle via ILatticeViewFactory.GetAsync(...) (or Create) and read through it instead.");
    }

    private IHostApplicationLifetime? _lifetime;
    private bool _lifetimeResolved;

    /// <summary>
    /// Resolves the optional <see cref="IHostApplicationLifetime"/> from the
    /// activation's service provider. Cached after first lookup. Returns
    /// <see langword="null"/> on non-hosted test activations (which do not
    /// register the lifetime), in which case <see cref="ThrowIfShuttingDown"/>
    /// is a no-op. Mirrors the lazy-resolve pattern the atomic-write saga
    /// coordinator established.
    /// </summary>
    private IHostApplicationLifetime? ResolveLifetime()
    {
        if (_lifetimeResolved) return _lifetime;
        _lifetimeResolved = true;
        _lifetime = services.GetService<IHostApplicationLifetime>();
        return _lifetime;
    }

    private IWalSaturationSignal? _saturationSignal;
    private bool _saturationSignalResolved;

    /// <summary>
    /// Resolves the optional <see cref="IWalSaturationSignal"/> from the
    /// activation's service provider. Cached after first lookup. Returns
    /// <see langword="null"/> on non-hosted test activations (which do not
    /// register the signal), in which case snapshot-open admission control
    /// (<see cref="LatticeOptions.ShedSnapshotOpensWhenSaturated"/>) is a no-op.
    /// Mirrors <see cref="ResolveLifetime"/> and the atomic-write saga's lazy
    /// signal resolve. The cached instance reads the current regime live, so a
    /// later transition is observed without re-resolving.
    /// </summary>
    private IWalSaturationSignal? ResolveSaturationSignal()
    {
        if (_saturationSignalResolved) return _saturationSignal;
        _saturationSignalResolved = true;
        _saturationSignal = services.GetService<IWalSaturationSignal>();
        return _saturationSignal;
    }

    /// <summary>
    /// Fast-fails a public write entry point with
    /// <see cref="LatticeShuttingDownException"/> when the host has begun
    /// shutting down, before the call touches the activation directory or
    /// dispatches to the write-ahead-log writer. A no-op on a healthy host
    /// or a non-hosted test activation. Every public mutation method calls
    /// this first so a single <c>is LatticeShuttingDownException</c> check on
    /// the caller covers every write path, not just the atomic-write saga.
    /// The steady-state healthy path is a cached field read plus a struct
    /// token check - no allocation.
    /// </summary>
    private void ThrowIfShuttingDown()
    {
        if (ResolveLifetime() is { } lifetime && lifetime.ApplicationStopping.IsCancellationRequested)
            throw new LatticeShuttingDownException(
                $"Write to tree '{TreeId}' refused: the silo is shutting down (ApplicationStopping is signalled); "
                + "the write was not dispatched to the write-ahead-log writer.");
    }


    private async Task PublishEventAsync(LatticeTreeEventKind kind, string? key = null, int? shardIndex = null)
    {
        var opts = Options;
        if (!await _eventsGate.IsEnabledAsync(grainFactory, TreeId, opts)) return;
        var evt = LatticeEventPublisher.CreateEvent(kind, TreeId, key, shardIndex);
        await LatticeEventPublisher.PublishAsync(services, opts, evt, logger);
    }

    public Task<byte[]?> GetAsync(string key, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedViewRead();
        ArgumentNullException.ThrowIfNull(key);
        var allowed = IsPointReadAllowedAsync(key, cancellationToken);
        if (allowed.IsCompletedSuccessfully)
        {
            if (!allowed.GetAwaiter().GetResult())
            {
                return Task.FromResult<byte[]?>(null);
            }

            // Read-path value-decoder boundary: strip the per-value envelope on
            // the way out to the caller. Zero-cost when inactive (cached bool):
            // the default null decoder resolves inactive and GetAsyncCore's task
            // is returned directly, byte-for-byte identical to the pre-seam path.
            var core = GetAsyncCore(key, cancellationToken);
            return ValueDecoderActive ? DecodePointReadAsync(core, cancellationToken) : core;
        }
        return GetEnforcedSlowAsync(allowed, key, cancellationToken);
    }

    private async Task<byte[]?> GetEnforcedSlowAsync(ValueTask<bool> allowed, string key, CancellationToken cancellationToken)
    {
        // Denied point read reads as absent (not-found), never throws.
        if (!await allowed)
        {
            return null;
        }

        var value = await GetAsyncCore(key, cancellationToken);
        return ValueDecoderActive ? await DecodeValueAsync(value, cancellationToken) : value;
    }

    async Task<byte[]?> ISystemLattice.GetAsync(string key, CancellationToken cancellationToken)
    {
        EnsureInternalOrigin(LatticeOperation.Read);
        using var _ = LatticeSystemTreeBoundary.Enter();
        return await GetAsyncCore(key, cancellationToken);
    }

    private async Task<byte[]?> GetAsyncCore(string key, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(key);
        cancellationToken.ThrowIfCancellationRequested();

        // Caller-visible per-call envelope + per-attempt sub-stage attribution.
        // GetDuration tracks the end-to-end wall-clock cost of one
        // ILattice.GetAsync; GetStageDuration tagged stage=(route|shard)
        // splits the envelope into routing-resolution vs the inner shard
        // RPC so a stale-routing storm shows up as multiple route+shard
        // observations per envelope rather than one inflated envelope cell.
        //
        // The retry loop is inlined (rather than delegated to
        // RetryOnStaleRoutingAsync) so the per-stage measurements live on
        // the method's own async state machine instead of a per-call
        // closure capturing `this`, `key`, and `stageTagTree`. Mirrors the
        // hot-path inlining choice in SetAsyncCore - the cost is a
        // duplicated retry-loop shape, the benefit is one fewer
        // allocation per call on the busiest public read entry point.
        var stageTagTree = StageTagTree;
        var envelopeStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        OpeningLeafWait? openingWait = null;
        try
        {
            var deadline = DateTime.UtcNow + StaleRoutingReadRetryBudget;
            var staleRetry = 0;
            var openingPauses = 0;
            var invalidOpRetried = false;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    IShardRootGrain shard;
                    var routeStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
                    try
                    {
                        shard = GetShardGrain(key, await GetRoutingAsync());
                    }
                    finally
                    {
                        LatticeMetrics.GetStageDuration.Record(
                            System.Diagnostics.Stopwatch.GetElapsedTime(routeStartTicks).TotalMilliseconds,
                            stageTagTree, LatticeMetrics.StageRouteTag,
                            StageTagTenant);
                    }
                    var shardStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
                    try
                    {
                        // Issue #3474: try the interleavable optimistic read first so
                        // concurrent point reads on one shard root overlap; an
                        // unvalidated result (routing moved under the read) falls
                        // through to the serial read, which preserves the U9h-C
                        // contract documented on IShardRootGrain.GetAsync.
                        if (Options.OptimisticShardRootPointReads)
                        {
                            var optimistic = await shard.TryGetOptimisticAsync(key);
                            if (optimistic.IsValidated)
                            {
                                return optimistic.Value;
                            }
                        }

                        return await shard.GetAsync(key);
                    }
                    finally
                    {
                        LatticeMetrics.GetStageDuration.Record(
                            System.Diagnostics.Stopwatch.GetElapsedTime(shardStartTicks).TotalMilliseconds,
                            stageTagTree, LatticeMetrics.StageShardTag,
                            StageTagTenant);
                    }
                }
                catch (StaleShardRoutingException)
                {
                    if (DateTime.UtcNow >= deadline) throw;
                    InvalidateShardMap();
                    await PaceStaleRoutingReadRetryAsync(staleRetry++, cancellationToken);
                }
                catch (StaleTreeRoutingException)
                {
                    if (DateTime.UtcNow >= deadline) throw;
                    if (!TryInvalidateStaleAlias()) throw;
                    await PaceStaleRoutingReadRetryAsync(staleRetry++, cancellationToken);
                }
                catch (ShardActivationTimeoutException)
                {
                    // Seed-timeout is retriable by construction; absorb
                    // into the wall-clock budget with a per-attempt
                    // backoff (mirrors RetryOnStaleRoutingAsync).
                    if (DateTime.UtcNow >= deadline) throw;
                    await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
                }
                catch (Exception churnEx) when (ShardActivationRetry.IsTransientSiloChurn(churnEx))
                {
                    // Target activation's host is restarting, draining, or
                    // has just left the cluster (SiloUnavailableException, or
                    // a forward-to-deactivating rejection); the directory
                    // re-places it on retry, so absorb within the budget.
                    if (DateTime.UtcNow >= deadline) throw;
                    await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
                }
                catch (Exception opening) when (ShardActivationRetry.IsRetryableSaturation(opening))
                {
                    // The key's leaf is still opening and refuses at once (issue #7015).
                    openingWait ??= WaitForOpeningLeaf(envelopeStartTicks);
                    if (!await openingWait.PauseAsync(openingPauses++, cancellationToken)) throw;
                    LatticeOpeningLeafContext.MarkRepeated();
                }
                catch (InvalidOperationException ex)
                {
                    if (invalidOpRetried) throw;
                    if (!TryInvalidateStaleAlias(ex)) throw;
                    invalidOpRetried = true;
                }
            }
        }
        finally
        {
            openingWait?.Dispose();
            LatticeMetrics.GetDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(envelopeStartTicks).TotalMilliseconds,
                stageTagTree,
                StageTagTenant);
        }
    }

    public async Task<VersionedValue> GetWithVersionAsync(string key, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedViewRead();
        ArgumentNullException.ThrowIfNull(key);
        cancellationToken.ThrowIfCancellationRequested();
        // Denied point read reads as absent: an empty VersionedValue
        // (Value=null, Version=Zero), matching missing-key semantics, never throws.
        if (!await IsPointReadAllowedAsync(key, cancellationToken))
        {
            return new VersionedValue();
        }

        return await GetWithVersionCoreAsync(key, decode: true, cancellationToken);
    }

    /// <summary>
    /// Shared versioned point-read body behind the public
    /// <see cref="GetWithVersionAsync"/> surface and the internal
    /// <see cref="ReadStoredWithVersionAsync"/> replication-apply read.
    /// <paramref name="decode"/> selects whether the read-path value-decoder
    /// boundary runs: <c>true</c> for the client-facing surface (strip the
    /// per-value schema envelope on the way out), <c>false</c> for internal
    /// system-origin callers, which must observe the stored (envelope) form
    /// verbatim per the store-verbatim invariant documented on
    /// <see cref="ILatticeValueDecoder"/>.
    /// </summary>
    private async Task<VersionedValue> GetWithVersionCoreAsync(string key, bool decode, CancellationToken cancellationToken)
    {
        // Caller-visible per-call envelope. GetWithVersionDuration is the
        // single-observation envelope histogram; no per-stage decomposition
        // is published here today because the path is structurally identical
        // to GetAsync (one routing + one shard RPC) and the stage split on
        // GetAsync covers the same diagnostic surface. Operators triaging a
        // versioned-read latency tail can pivot on get.stage.duration.
        //
        // The retry loop is inlined (rather than delegated to
        // RetryOnStaleRoutingAsync) so the per-call success path takes no
        // closure / delegate allocation. Mirrors the hot-path inlining
        // choice in GetAsyncCore - the cost is a duplicated retry-loop
        // shape, the benefit is one closure object + one Func<Task<T>>
        // delegate + one inner async state machine box eliminated per call
        // on a busy public read entry point. The retry semantics are
        // bit-identical to RetryOnStaleRoutingAsync (same deadline, same
        // four catch arms in the same order).
        var stageTagTree = StageTagTree;
        var envelopeStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        OpeningLeafWait? openingWait = null;
        try
        {
            var deadline = DateTime.UtcNow + StaleRoutingReadRetryBudget;
            var staleRetry = 0;
            var openingPauses = 0;
            var invalidOpRetried = false;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    var shard = GetShardGrain(key, await GetRoutingAsync());
                    var versioned = await shard.GetWithVersionAsync(key);
                    // Read-path value-decoder boundary: strip the per-value
                    // envelope from the versioned read's value. Zero-cost when
                    // inactive (cached bool) - the versioned value is returned
                    // verbatim on the default null-decoder path.
                    if (decode && ValueDecoderActive && versioned.Value is not null)
                    {
                        var decoded = await DecodeValueAsync(versioned.Value, cancellationToken);
                        return versioned with { Value = decoded };
                    }
                    return versioned;
                }
                catch (StaleShardRoutingException)
                {
                    if (DateTime.UtcNow >= deadline) throw;
                    InvalidateShardMap();
                    await PaceStaleRoutingReadRetryAsync(staleRetry++, cancellationToken);
                }
                catch (StaleTreeRoutingException)
                {
                    if (DateTime.UtcNow >= deadline) throw;
                    if (!TryInvalidateStaleAlias()) throw;
                    await PaceStaleRoutingReadRetryAsync(staleRetry++, cancellationToken);
                }
                catch (ShardActivationTimeoutException)
                {
                    // Seed-timeout is retriable by construction; absorb
                    // into the wall-clock budget with a per-attempt
                    // backoff (mirrors RetryOnStaleRoutingAsync).
                    if (DateTime.UtcNow >= deadline) throw;
                    await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
                }
                catch (Exception churnEx) when (ShardActivationRetry.IsTransientSiloChurn(churnEx))
                {
                    // Target activation's host is restarting, draining, or
                    // has just left the cluster (SiloUnavailableException, or
                    // a forward-to-deactivating rejection); the directory
                    // re-places it on retry, so absorb within the budget.
                    if (DateTime.UtcNow >= deadline) throw;
                    await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
                }
                catch (Exception opening) when (ShardActivationRetry.IsRetryableSaturation(opening))
                {
                    // The key's leaf is still opening and refuses at once (issue #7015).
                    openingWait ??= WaitForOpeningLeaf(envelopeStartTicks);
                    if (!await openingWait.PauseAsync(openingPauses++, cancellationToken)) throw;
                    LatticeOpeningLeafContext.MarkRepeated();
                }
                catch (InvalidOperationException ex)
                {
                    if (invalidOpRetried) throw;
                    if (!TryInvalidateStaleAlias(ex)) throw;
                    invalidOpRetried = true;
                }
            }
        }
        finally
        {
            openingWait?.Dispose();
            LatticeMetrics.GetWithVersionDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(envelopeStartTicks).TotalMilliseconds,
                stageTagTree,
                StageTagTenant);
        }
    }

    public Task<bool> ExistsAsync(string key, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedViewRead();
        ArgumentNullException.ThrowIfNull(key);
        var allowed = IsPointReadAllowedAsync(key, cancellationToken);
        if (allowed.IsCompletedSuccessfully)
        {
            return allowed.GetAwaiter().GetResult()
                ? ExistsAsyncCore(key, cancellationToken)
                : Task.FromResult(false);
        }
        return ExistsEnforcedSlowAsync(allowed, key, cancellationToken);
    }

    private async Task<bool> ExistsEnforcedSlowAsync(ValueTask<bool> allowed, string key, CancellationToken cancellationToken)
    {
        // Denied point read reads as absent (not-found), never throws.
        return await allowed && await ExistsAsyncCore(key, cancellationToken);
    }

    async Task<bool> ISystemLattice.ExistsAsync(string key, CancellationToken cancellationToken)
    {
        EnsureInternalOrigin(LatticeOperation.Read);
        using var _ = LatticeSystemTreeBoundary.Enter();
        return await ExistsAsyncCore(key, cancellationToken);
    }

    private async Task<bool> ExistsAsyncCore(string key, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(key);
        cancellationToken.ThrowIfCancellationRequested();

        // Caller-visible per-call envelope. ExistsDuration is the
        // single-observation envelope histogram; no per-stage decomposition
        // is published here today (structurally identical to GetAsync at
        // the LatticeGrain layer; operators triaging an existence-probe
        // latency tail can pivot on get.stage.duration).
        //
        // The retry loop is inlined (rather than delegated to
        // RetryOnStaleRoutingAsync) so the per-call success path takes no
        // closure / delegate allocation. Mirrors the hot-path inlining
        // choice in GetAsyncCore - the cost is a duplicated retry-loop
        // shape, the benefit is one closure object + one Func<Task<T>>
        // delegate + one inner async state machine box eliminated per call
        // on a busy public read entry point. The retry semantics are
        // bit-identical to RetryOnStaleRoutingAsync (same deadline, same
        // four catch arms in the same order).
        var stageTagTree = StageTagTree;
        var envelopeStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        OpeningLeafWait? openingWait = null;
        try
        {
            var deadline = DateTime.UtcNow + StaleRoutingReadRetryBudget;
            var staleRetry = 0;
            var openingPauses = 0;
            var invalidOpRetried = false;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    var shard = GetShardGrain(key, await GetRoutingAsync());
                    return await shard.ExistsAsync(key);
                }
                catch (StaleShardRoutingException)
                {
                    if (DateTime.UtcNow >= deadline) throw;
                    InvalidateShardMap();
                    await PaceStaleRoutingReadRetryAsync(staleRetry++, cancellationToken);
                }
                catch (StaleTreeRoutingException)
                {
                    if (DateTime.UtcNow >= deadline) throw;
                    if (!TryInvalidateStaleAlias()) throw;
                    await PaceStaleRoutingReadRetryAsync(staleRetry++, cancellationToken);
                }
                catch (ShardActivationTimeoutException)
                {
                    // Seed-timeout is retriable by construction; absorb
                    // into the wall-clock budget with a per-attempt
                    // backoff (mirrors RetryOnStaleRoutingAsync).
                    if (DateTime.UtcNow >= deadline) throw;
                    await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
                }
                catch (Exception churnEx) when (ShardActivationRetry.IsTransientSiloChurn(churnEx))
                {
                    // Target activation's host is restarting, draining, or
                    // has just left the cluster (SiloUnavailableException, or
                    // a forward-to-deactivating rejection); the directory
                    // re-places it on retry, so absorb within the budget.
                    if (DateTime.UtcNow >= deadline) throw;
                    await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
                }
                catch (Exception opening) when (ShardActivationRetry.IsRetryableSaturation(opening))
                {
                    // The key's leaf is still opening and refuses at once (issue #7015).
                    openingWait ??= WaitForOpeningLeaf(envelopeStartTicks);
                    if (!await openingWait.PauseAsync(openingPauses++, cancellationToken)) throw;
                    LatticeOpeningLeafContext.MarkRepeated();
                }
                catch (InvalidOperationException ex)
                {
                    if (invalidOpRetried) throw;
                    if (!TryInvalidateStaleAlias(ex)) throw;
                    invalidOpRetried = true;
                }
            }
        }
        finally
        {
            openingWait?.Dispose();
            LatticeMetrics.ExistsDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(envelopeStartTicks).TotalMilliseconds,
                stageTagTree,
                StageTagTenant);
        }
    }

    public async Task<Dictionary<string, byte[]>> GetManyAsync(List<string> keys, CancellationToken cancellationToken = default)
    {
        var gated = await GetManyGatedAsync(keys, cancellationToken);
        return gated.Values;
    }

    /// <summary>
    /// The gate-accounting entry point (issue #2277). Identical read, and it
    /// additionally reports how many requested keys the read-path filter removed,
    /// which is the one fact a caller cannot recover from the returned rows: a
    /// pruned key and a never-written key are the same observation there.
    /// </summary>
    public Task<GatedMultiReadResult> GetManyWithGateAccountingAsync(
        List<string> keys, CancellationToken cancellationToken = default) =>
        GetManyGatedAsync(keys, cancellationToken);

    private async Task<GatedMultiReadResult> GetManyGatedAsync(List<string> keys, CancellationToken cancellationToken)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedViewRead();
        ArgumentNullException.ThrowIfNull(keys);
        cancellationToken.ThrowIfCancellationRequested();

        // Read-path access-gate key-filter. GetMany is a multi-key point read,
        // so a single Read request is authorized for the tree and the returned
        // filter (if any) prunes the requested keys up front - unauthorized keys
        // are never fanned out to a leaf, so their values are never read on the
        // silo, let alone returned to the caller. On the default (null gate /
        // system-origin) path the filter is null and the caller's list is used
        // unchanged with no per-key work or allocation.
        //
        // The prune COUNT is carried out to the caller (issue #2277). It is the
        // only seam that knows it: downstream, a pruned key is byte-identical to
        // a key that was never written, so a caller reading coverage from the
        // returned rows classifies an entry it is merely not authorized to see as
        // an entry that does not exist. Never the identities - a prune list names
        // the keys the caller was refused and turns any multi-get into an
        // authorization oracle.
        var prunedByAccessGate = 0;
        var keyFilter = await ResolveMultiReadKeyFilterAsync(cancellationToken);
        if (keyFilter is not null)
        {
            var filtered = new List<string>(keys.Count);
            foreach (var k in keys)
            {
                if (k is not null && keyFilter(k))
                    filtered.Add(k);
            }

            prunedByAccessGate = keys.Count - filtered.Count;
            keys = filtered;
        }

        // Caller-visible per-call envelope. GetManyDuration tracks the
        // wall-clock cost of one ILattice.GetManyAsync (including the
        // outer stale-routing retry loop below and the inner
        // snapshot-retry loop in GetManyAsyncCore). GetManyStageDuration
        // tagged stage=(route|bucket|fanout|merge) is recorded per inner
        // attempt inside GetManyAsyncCore so the dominant sub-cost is
        // attributable without a profile. Mirrors the per-attempt
        // accumulation pattern on SetManyAsync.
        var stageTagTree = StageTagTree;
        var envelopeStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        using var openingWait = WaitForOpeningLeaf(envelopeStartTicks);
        try
        {
            // Deadline-bounded stale-routing retry loop, symmetric with
            // SetAsyncCore. Under a cascading mid-saga reshard the previous
            // single-shot catch-and-retry shape exhausted on the second
            // stale-routing throw and the exception propagated out of a
            // continuous read - which a strict-atomic-visibility caller
            // counts as a violation. The wall-clock budget mirrors
            // SetAsyncCore's so reads and writes absorb the same topology
            // storm in lockstep. Asymmetric InvalidOperationException
            // handling preserves tree-deletion semantics (single retry
            // only, so a deleted tree surfaces in <2s rather than after
            // 60s).
            var deadline = DateTime.UtcNow + StaleRoutingReadRetryBudget;
            var staleRetry = 0;
            var invalidOpRetried = false;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    var many = await GetManyAsyncCore(keys, stageTagTree, openingWait, cancellationToken);
                    // Read-path value-decoder boundary: strip the per-value
                    // envelope from each returned value. Zero-cost when inactive
                    // (cached bool) - the dictionary is returned verbatim on the
                    // default null-decoder path with no extra allocation.
                    if (ValueDecoderActive && many.Count > 0)
                    {
                        await DecodeManyInPlaceAsync(many, cancellationToken);
                    }
                    return new GatedMultiReadResult
                    {
                        Values = many,
                        PrunedByAccessGate = prunedByAccessGate,
                    };
                }
                catch (StaleShardRoutingException)
                {
                    if (DateTime.UtcNow >= deadline) throw;
                    InvalidateShardMap();
                    await PaceStaleRoutingReadRetryAsync(staleRetry++, cancellationToken);
                }
                catch (StaleTreeRoutingException)
                {
                    if (DateTime.UtcNow >= deadline) throw;
                    if (!TryInvalidateStaleAlias()) throw;
                    await PaceStaleRoutingReadRetryAsync(staleRetry++, cancellationToken);
                }
                catch (InvalidOperationException ex)
                {
                    if (invalidOpRetried) throw;
                    if (!TryInvalidateStaleAlias(ex)) throw;
                    invalidOpRetried = true;
                }
            }
        }
        finally
        {
            LatticeMetrics.GetManyDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(envelopeStartTicks).TotalMilliseconds,
                stageTagTree,
                StageTagTenant);
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<Dictionary<string, byte[]>> GetManyAsyncCore(
        List<string> keys, KeyValuePair<string, object?> stageTagTree, OpeningLeafWait openingWait,
        CancellationToken cancellationToken, Dictionary<Guid, TxStatus>? gatedSnapshot = null)
    {
        string physicalTreeId;
        ShardMap shardMap;
        var initialRouteStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            (physicalTreeId, shardMap) = await GetRoutingAsync();
        }
        finally
        {
            LatticeMetrics.GetManyStageDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(initialRouteStartTicks).TotalMilliseconds,
                stageTagTree, LatticeMetrics.StageRouteTag,
                StageTagTenant);
        }
        var registry = grainFactory.GetLatticeRegistry();

        // Double-checked snapshot retry: pre-fetch a TxRegistry snapshot
        // (snap1), fan out under that ambient view, then re-fetch
        // (snap2) and confirm no saga transitioned InFlight->Committed
        // during the fan-out. The single-shot snapshot pattern is
        // insufficient because per-leaf drain into Entries on
        // ApplyTxCommit is irreversible: a reader whose snap1 was
        // taken before MarkCommittedAsync but whose fan-out reaches
        // some leaves after their drain will see drained leaves return
        // post-saga Entries (no pending entry to gate visibility) while
        // sibling undrained leaves consult snap1.InFlight and fall
        // through to pre-saga Entries - split-observation that defeats
        // strict per-tree atomic visibility. Retrying with snap2 (now
        // reflecting the committed transition) makes the next fan-out
        // observe the saga as Committed everywhere, so undrained
        // leaves surface pending.value (post) and drained leaves'
        // Entries=post are consistent.
        //
        // A topology change is the second source of split observation:
        // grouping keys by a shard map that is then swapped mid-fan-out
        // routes some keys to a source shard that has already
        // shadow-forwarded its slots to the new owner (post) while
        // sibling keys still resolve to undrained owners (pre). Like the
        // CountAsync path, we therefore capture the map version at the
        // start of each attempt, re-group under the current map, and
        // discard-and-retry if the version moves while the fan-out is in
        // flight, re-resolving routing under the fresh map.
        //
        // This map-version guard is the reader-side half of the
        // mid-reshard atomic-visibility defense. It catches the case
        // where the shard map is swapped while this fan-out is in flight,
        // forcing a re-fan under the fresh map. The authoritative half
        // lives in the split coordinator's Swap phase
        // (TreeShardSplitGrain.SwapAsync), which performs a final
        // moved-slot drain after the source freezes its writes and BEFORE
        // the registry map flips, so the destination provably holds every
        // committed value for a migrating slot by the time any reader can
        // route to it. Together they close the window in which a reader
        // could observe a migrating slot's drained historical value
        // (IsMigrated=true, no shadow marker) for some keys while other
        // keys show the post-saga value within a single observed map
        // version.
        var maxRetries = gatedSnapshot is null ? Math.Max(1, Options.MaxScanRetries) : 1;
        LatticeTransactionOutcomeUnavailableException? unavailableCause = null;
        for (int attempt = 0; attempt < maxRetries; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            unavailableCause = null;
            if (attempt > 0)
            {
                InvalidateShardMap();
                var retryRouteStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
                try
                {
                    (physicalTreeId, shardMap) = await GetRoutingAsync();
                }
                finally
                {
                    LatticeMetrics.GetManyStageDuration.Record(
                        System.Diagnostics.Stopwatch.GetElapsedTime(retryRouteStartTicks).TotalMilliseconds,
                        stageTagTree, LatticeMetrics.StageRouteTag,
                        StageTagTenant);
                }
            }

            var versionAtStart = shardMap.Version;

            // Group keys by shard under the map snapshot captured for
            // this attempt.
            //
            // Presize discipline (see also the ConcurrentDictionary
            // presize below): the bucket set holds at most one entry per
            // distinct physical shard that owns at least one of the
            // requested keys. Physical shard indices live in a tiny dense
            // domain, so ShardFanout buckets into an array indexed by that
            // index rather than hashing it once per key (see
            // ShardFanoutBuckets). The ShardMap caches its physical-shard
            // set on first call so the .Count lookup is O(1) after the
            // first resolve. Each per-shard bucket list is presized to the
            // shard-fair fraction of the batch (floored at 4, capped at
            // 256), which removes the geometric 0->4->8->... grow chain
            // without pre-allocating the whole batch per shard. This is the
            // locus called out as carry-forward item #3 in
            // POSTMORTEM-2026-06-09-retry-on-stale-routing-tstate.
            var bucketStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            ShardFanoutBuckets<string> shardBuckets = default;
            int fastShardIdx = 0;
            List<string>? fastBucket = null;
            try
            {
                var physicalShards = shardMap.GetPhysicalShardIndices();
                var physicalShardCount = physicalShards.Count;
                if (physicalShardCount == 1 && keys.Count > 0)
                {
                    // Single physical shard: every key provably resolves to the
                    // one shard, so skip the shard-bucketing dictionary and its
                    // per-shard bucket list entirely and route the caller's key
                    // list straight through as the single bucket. GetManyAsync
                    // never mutates the list, so reusing it is safe. Resolve one
                    // representative key for the physical shard index (all keys
                    // resolve identically under a one-shard map). This is the
                    // dominant case for a single-shard tree and removes the
                    // Dictionary<int, List<string>> plus the per-shard List copy
                    // from the batch-read hot path.
                    fastShardIdx = shardMap.Resolve(keys[0]);
                    fastBucket = keys;
                }
                else
                {
                    shardBuckets = ShardFanout.BucketKeys(
                        keys,
                        shardMap,
                        physicalShards,
                        ShardFanout.BucketCapacity(keys.Count, physicalShardCount));
                    if (shardBuckets.Count == 1)
                    {
                        // Multi-shard map but every requested key happened to
                        // land on one shard: take the same single-shard fan-out
                        // fast path below (skip the concurrent merge + copy),
                        // reusing the already-built bucket.
                        foreach (var (idx, bucket) in shardBuckets)
                        {
                            fastShardIdx = idx;
                            fastBucket = bucket;
                        }
                    }
                }
            }
            finally
            {
                LatticeMetrics.GetManyStageDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(bucketStartTicks).TotalMilliseconds,
                    stageTagTree, LatticeMetrics.StageBucketTag,
                    StageTagTenant);
            }

#if LATTICE_DIAG
            DiagSink.Write($"[DIAG reader-batch-enter] tree={physicalTreeId} attempt={attempt} keyCount={keys.Count} bucketCount={(fastBucket != null ? 1 : shardBuckets.Count)} buckets=[{(fastBucket != null ? $"s{fastShardIdx}:[{string.Join(',', fastBucket)}]" : DescribeBuckets(shardBuckets))}]");
#endif

            // Fan-out stage: registry-snapshot probe + per-shard parallel
            // fetch. The snapshot probe is part of the fan-out (it sets up
            // the ambient visibility view every per-shard task reads under)
            // so attributing it to a separate "snapshot" stage would
            // fragment the fan-out's wall-clock without buying
            // diagnostic value at the per-call granularity.
            // Fan-out result: exactly one of these is populated per attempt.
            // The multi-shard path fans out into `concurrent` (parallel
            // TryAdd fan-in) and copies it to a plain Dictionary only once the
            // stability checks pass; the single-shard fast path skips the
            // concurrent merge target entirely and captures the one shard's
            // own result dictionary in `singleShardFetched`, handing it back
            // verbatim (no copy) when stable.
            // Registry-verification passes (issue #3641). Pass 0 fans out under
            // snap1, or - when snap1 could not be fetched - under the "snapshot
            // unavailable" marker. When pass 0 ran under snap1 but its stability
            // is Unverifiable (the post-fan-out probe or disambiguation snapshot
            // failed in transport), one strict pass re-runs the fan-out under the
            // marker: its completion proves no leaf needed a saga decision, which
            // is the only condition under which an unverified result is safe
            // (ReaderStabilityGate.Decide). A strict pass that reaches a prepared
            // key throws the typed exception, and the attempt is retried.
            ConcurrentDictionary<string, byte[]>? concurrent = null;
            Dictionary<string, byte[]>? singleShardFetched = null;
            RegistrySnapshotPair snap1Pair = default;
            var strictPass = false;
            bool returning = false;
            Dictionary<string, byte[]>? result = null;
            for (var pass = 0; pass < 2; pass++)
            {
                concurrent = null;
                singleShardFetched = null;
                var reachedUnresolvablePrepare = false;
                var fanoutStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
                try
                {
                    if (pass == 0)
                    {
                        snap1Pair = gatedSnapshot is null
                            ? await FetchRegistrySnapshotAsync()
                            : new RegistrySnapshotPair(gatedSnapshot, 0);
                        strictPass = !snap1Pair.Available;
                    }

                    try
                    {
                        if (fastBucket != null)
                        {
                            // Single-shard fast path: every requested key routes to one
                            // physical shard (the dominant case, and the only case for a
                            // single-shard tree), so skip the per-call ConcurrentDictionary
                            // merge target, the parallel fan-out, and the final
                            // ConcurrentDictionary -> Dictionary copy. Issue one
                            // IShardRootGrain.GetManyAsync under the snapshot scope and take
                            // its own result dictionary directly. This mirrors the shard
                            // grain's single-leaf fast path in TraverseForBatchReadAsync one
                            // layer down. The per-shard ShardActivationRetry wrap, the
                            // snapshot scope, and the topology + snap2 stability checks and
                            // retry below are all identical to the multi-shard path, so
                            // atomic visibility is unchanged.
                            var shard = GetShardGrainByIndex(physicalTreeId, fastShardIdx);
                            // Capture both arguments in this scope, not fastBucket's
                            // enclosing attempt scope (an extra display-class allocation).
                            var shardKeys = fastBucket;
                            using (BeginRegistryScope(snap1Pair, strictPass))
                            {
                                singleShardFetched = await ReadShardAsync(
                                    () => shard.GetManyAsync(shardKeys), openingWait, cancellationToken);
                            }
                        }
                        else
                        {
                            // Presize the per-call merge target: the per-shard
                            // FetchFromShardAsync workers TryAdd one entry per
                            // returned key, so the steady-state final size is
                            // bounded by keys.Count (less when some keys are
                            // absent on the leaf). concurrencyLevel is the
                            // distinct-shard count - one writer per shard task -
                            // which matches the actual parallel-TryAdd fan-in
                            // without over-segmenting the bucket array. Both
                            // arguments must be >= 1 (ConcurrentDictionary's
                            // constructor rejects 0); the keys.Count == 0 entry
                            // point (legal per the public ILattice.GetManyAsync
                            // surface, exercised by GetManyAsync_returns_empty_for_no_keys)
                            // makes both shardBuckets.Count and keys.Count zero,
                            // so a Math.Max(1, ...) floor on each preserves the
                            // presize semantics on the common path while keeping
                            // the empty-batch path well-defined.
                            concurrent = new ConcurrentDictionary<string, byte[]>(
                                concurrencyLevel: Math.Max(1, shardBuckets.Count),
                                capacity: Math.Max(1, keys.Count));
                            using (BeginRegistryScope(snap1Pair, strictPass))
                            {
                                var tasks = new List<Task>(shardBuckets.Count);
                                foreach (var (shardIdx, bucket) in shardBuckets)
                                {
                                    var shard = GetShardGrainByIndex(physicalTreeId, shardIdx);
                                    tasks.Add(FetchFromShardAsync(shard, shardIdx, bucket, concurrent, attempt, openingWait, cancellationToken));
                                }
                                await Task.WhenAll(tasks);
                            }
                        }
                    }
                    catch (LatticeTransactionOutcomeUnavailableException ex) when (strictPass)
                    {
                        // A leaf reached a prepared key with no single decision
                        // view to resolve it against: the read depends on the
                        // registry, so this attempt cannot be certified.
                        unavailableCause = ex;
                        reachedUnresolvablePrepare = true;
                    }
                }
                finally
                {
                    LatticeMetrics.GetManyStageDuration.Record(
                        System.Diagnostics.Stopwatch.GetElapsedTime(fanoutStartTicks).TotalMilliseconds,
                        stageTagTree, LatticeMetrics.StageFanOutTag,
                        StageTagTenant);
                }

                if (reachedUnresolvablePrepare) break;

                // Merge stage: topology-stability check + snap2 stability
                // check + final ConcurrentDictionary -> Dictionary
                // materialise on the happy path. Recorded once per pass
                // even when a topology-version drift or snap2 mismatch
                // forces a retry, so operators see the wasted-attempt
                // cost.
                var mergeStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
                var repass = false;
                try
                {
                    // Unconditional topology-stability check: if the shard-map
                    // version moved while the fan-out was in flight, the per-shard
                    // reads may have spanned an inconsistent snapshot (some keys
                    // routed to a shadow-forwarded source owner, others to the new
                    // owner). Discard and retry against the fresh map.
                    var shardMapNow = await registry.GetShardMapAsync(TreeId) ?? shardMap;
                    if (shardMapNow.Version != versionAtStart)
                    {
#if LATTICE_DIAG
                        DiagSink.Write($"[DIAG reader-topology-retry] tree={physicalTreeId} attempt={attempt} versionAtStart={versionAtStart} versionNow={shardMapNow.Version}");
#endif
                    }
                    else
                    {
                        // A strict pass that completed resolved no prepared key;
                        // under a snapshot that is not observable, so the rule
                        // is fed the conservative answer.
                        var verdict = gatedSnapshot is not null
                            ? ReaderStabilityVerdict.Stable
                            : strictPass
                            ? ReaderStabilityVerdict.Unverifiable
                            : await ClassifySnap2Async(snap1Pair.Snap, snap1Pair.Revision);
                        if (ReaderStabilityGate.Decide(verdict, resolvedPreparedKey: !strictPass)
                            == ReaderAttemptDecision.Accept)
                        {
#if LATTICE_DIAG
                            var diagView = (IReadOnlyDictionary<string, byte[]>?)singleShardFetched ?? concurrent!;
                            DiagSink.Write($"[DIAG reader-batch-exit] tree={physicalTreeId} attempt={attempt} keyCount={keys.Count} returnedCount={diagView.Count} rounds=[{string.Join(',', diagView.Select(kv => $"{kv.Key}=r{DiagSink.DecodeRound(kv.Value)}"))}]");
#endif
                            // Single-shard fast path hands back the shard's own
                            // dictionary verbatim; multi-shard materialises the
                            // concurrent merge target into a plain Dictionary.
                            result = singleShardFetched ?? new Dictionary<string, byte[]>(concurrent!);
                            returning = true;
                        }
                        else if (verdict == ReaderStabilityVerdict.Unverifiable && !strictPass)
                        {
                            // The registry could not vouch for the snap1 pass:
                            // re-run it strictly within this attempt.
                            strictPass = true;
                            repass = true;
                        }
                        // else: a saga's InFlight->Committed transition raced our
                        // fan-out; retry with the fresh snapshot in scope.
                    }
#if LATTICE_DIAG
                    if (!returning && !repass) DiagSink.Write($"[DIAG reader-snapshot-retry] tree={physicalTreeId} attempt={attempt} returnedSoFar={(singleShardFetched?.Count ?? concurrent!.Count)}");
#endif
                }
                finally
                {
                    LatticeMetrics.GetManyStageDuration.Record(
                        System.Diagnostics.Stopwatch.GetElapsedTime(mergeStartTicks).TotalMilliseconds,
                        stageTagTree, LatticeMetrics.StageMergeTag,
                        StageTagTenant);
                }

                if (!repass) break;
            }

            if (returning) return result!;
        }

        if (unavailableCause is not null) throw OutcomeUnavailableAfterRetries(unavailableCause);
        if (gatedSnapshot is not null)
            throw new LatticeTransactionOutcomeUnavailableException(
                $"GetManyAsync for tree '{TreeId}' crossed a shard-map change during its decision-gated read.") { TreeId = TreeId };

        return await GetManyDecisionGatedAsync(keys, stageTagTree, openingWait, cancellationToken);

#if LATTICE_DIAG
        static string DescribeBuckets(ShardFanoutBuckets<string> buckets)
        {
            var parts = new List<string>(buckets.Count);
            foreach (var (shardIdx, bucket) in buckets)
                parts.Add($"s{shardIdx}:[{string.Join(',', bucket)}]");
            return string.Join(';', parts);
        }
#endif

        static async Task FetchFromShardAsync(
            IShardRootGrain shard,
            int shardIdx,
            List<string> keys,
            ConcurrentDictionary<string, byte[]> result,
            int attempt,
            OpeningLeafWait openingWait,
            CancellationToken cancellationToken)
        {
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG reader-shard-fanout-enter] shard={shardIdx} attempt={attempt} keys=[{string.Join(',', keys)}]");
#endif
            // Per-shard ShardActivationRetry wrap: a single shard's cold-start
            // seed-timeout retries only that shard, not the whole fan-out.
            // Healthy sibling tasks continue uninterrupted.
            var values = await ReadShardAsync(
                () => shard.GetManyAsync(keys), openingWait, cancellationToken);
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG reader-shard-fanout-exit] shard={shardIdx} attempt={attempt} returnedCount={values.Count} rounds=[{string.Join(',', values.Select(kv => $"{kv.Key}=r{DiagSink.DecodeRound(kv.Value)}"))}]");
#endif
            foreach (var (key, value) in values)
            {
                result[key] = value;
            }
        }
    }

    public Task SetAsync(string key, byte[] value, CancellationToken cancellationToken = default) =>
        SetJudgedOnceAsync(key, value, judgement: null, cancellationToken);

    /// <summary>
    /// The body of <see cref="SetAsync(string, byte[], CancellationToken)"/>. A
    /// non-null <paramref name="judgement"/> shares one write-interceptor verdict
    /// across the passes of a single replicated delivery (issue #5285); the
    /// public surface always passes <see langword="null"/>, so every public write
    /// is judged.
    /// </summary>
    private Task SetJudgedOnceAsync(string key, byte[] value, WriteJudgement? judgement, CancellationToken cancellationToken)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(key);
        ValidateWriteSize(key, value);
        EnforceAdmissionControl();
        var enforce = EnforcePointAsync(LatticeOperation.Write, key, cancellationToken);
        if (!enforce.IsCompletedSuccessfully)
            return SetEnforcedSlowAsync(enforce, key, value, judgement, cancellationToken);
        enforce.GetAwaiter().GetResult();
        var admit = ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (!admit.IsCompletedSuccessfully)
            return SetAdmitThenWriteAsync(admit, key, value, judgement, cancellationToken);
        admit.GetAwaiter().GetResult();
        if (WriteInterceptionActive)
            return SetGatedTailAsync(key, value, judgement, cancellationToken);
        return LatticeIdempotencyContext.IsActive
            ? RunMutationAsync(ct => SetAsyncCore(key, value, ct), cancellationToken)
            : SetAsyncCore(key, value, cancellationToken);
    }

    private async Task SetEnforcedSlowAsync(ValueTask enforce, string key, byte[] value, WriteJudgement? judgement, CancellationToken cancellationToken)
    {
        await enforce;

        // Admission is deliberately behind enforcement: it accounts against the
        // caller-asserted active tenant, so running it first would let an
        // unauthorized caller drive another tenant's quota and rate budget.
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        await SetGatedTailAsync(key, value, judgement, cancellationToken);
    }

    /// <summary>
    /// The post-gate tail of <see cref="SetAsync(string, byte[], CancellationToken)"/>:
    /// write interception followed by the mutation. Shared by the synchronous
    /// fast path and both slow-path continuations so the enforce-then-admit
    /// ordering is expressed exactly once.
    /// </summary>
    private async Task SetGatedTailAsync(string key, byte[] value, WriteJudgement? judgement, CancellationToken cancellationToken)
    {
        if (WriteInterceptionActive)
        {
            var outcome = await InterceptWriteOnceAsync(judgement, LatticeOperation.Write, key, value, ttl: null, cancellationToken);
            if (!outcome.Proceed) return;
            value = outcome.Value;
        }
        if (LatticeIdempotencyContext.IsActive)
            await RunMutationAsync(ct => SetAsyncCore(key, value, ct), cancellationToken);
        else
            await SetAsyncCore(key, value, cancellationToken);
    }

    async Task ISystemLattice.SetAsync(string key, byte[] value, CancellationToken cancellationToken)
    {
        EnsureInternalOrigin(LatticeOperation.Write);
        using var _ = LatticeSystemTreeBoundary.Enter();
        await SetAsyncCore(key, value, cancellationToken);
    }

    private async Task SetAsyncCore(string key, byte[] value, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        cancellationToken.ThrowIfCancellationRequested();
        LatticeTransactionContext.EnsureCurrent();

        // c2-xxvii envelope + sub-stage attribution. SetDuration tracks the caller-visible
        // wall-clock; SetStageDuration tagged with stage=
        // (gate|shard|publish) splits the envelope into its
        // three sub-spans (routing is folded into the shard stage, see
        // below) so the LatticeGrain-side overhead of one
        // single-key write is attributed alongside the existing
        // leaf-side / WAL-side instruments. Mirrors c2-xxiv on the
        // set-many path.
        var stageTagTree = StageTagTree;
        var setStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        OpeningLeafWait? openingWait = null;
        var openingPauses = 0;
        try
        {
            var gateStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                StartCompactionReminderEnsure();
                await EnsureMonitorAsync();
            }
            finally
            {
                LatticeMetrics.SetStageDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(gateStartTicks).TotalMilliseconds,
                    stageTagTree, LatticeMetrics.StageGateTag,
                    StageTagTenant);
            }
            cancellationToken.ThrowIfCancellationRequested();

            // Deadline-bounded stale-routing retry loop. Under a cascading
            // mid-saga reshard or online resize, a single ShardMap swap is
            // not the worst case - chains of adaptive shard splits during
            // a 4-to-8 reshard can produce multiple sequential stale-routing
            // throws on the same per-key write. The previous one-shot
            // catch-and-retry shape exhausted on the second throw and the
            // exception propagated into the saga, which then pivoted into
            // compensation on a write that would have succeeded with one
            // more refresh. The wall-clock budget here mirrors the saga's
            // own per-shard retry pattern (AtomicWriteGrain.MarkOneShardAsync
            // and CaptureShardAsync) and absorbs any reasonable topology
            // storm; if the topology genuinely never quiesces within the
            // budget, the original stale-routing throw still surfaces to
            // the caller.
            //
            // Important asymmetry: only the two topology-change exceptions
            // (StaleShardRoutingException, StaleTreeRoutingException)
            // benefit from the deadline-budget retry. InvalidOperationException
            // is typically permanent (e.g. tree deleted, alias removed) and
            // looping on it would mask deletion semantics and trip Orleans'
            // default response timeout on the caller side. Preserve the
            // pre-existing single-retry shape for that catch so a deleted
            // tree surfaces on the second throw, not after 60 seconds.
            var deadline = DateTime.UtcNow + StaleRoutingWriteRetryBudget;
            var refused = new RefusedCallRetry();
            var invalidOpRetried = false;
#if LATTICE_DIAG
            var swSetCore = System.Diagnostics.Stopwatch.StartNew();
            var setCoreAttempts = 0;
            DiagSink.Write($"[DIAG setcore-enter] tree={TreeId} key={key} round=r{DiagSink.DecodeRound(value)} deadlineMs={StaleRoutingWriteRetryBudget.TotalMilliseconds:F0}");
#endif
            // The shard stage covers route + shard.SetAsync + stale-
            // routing retries together because those three sub-spans
            // interleave inside the retry loop and a fresh route is
            // part of every retry iteration; splitting them further
            // would over-attribute the route stage on the no-retry
            // happy path which is the only path that matters for
            // steady-state attribution.
            var shardStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                while (true)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var shard = GetShardGrain(key, await GetRoutingAsync());
#if LATTICE_DIAG
                    setCoreAttempts++;
#endif
                    try
                    {
                        await shard.SetAsync(key, value);
                        break;
                    }
                    catch (StaleShardRoutingException stale)
                    {
#if LATTICE_DIAG
                        DiagSink.Write($"[DIAG setcore-stale-shard] tree={TreeId} key={key} attempt={setCoreAttempts} elapsedMs={swSetCore.Elapsed.TotalMilliseconds:F0} deadlineRemainMs={(deadline - DateTime.UtcNow).TotalMilliseconds:F0}");
#endif
                        if (DateTime.UtcNow >= deadline) throw;
                        InvalidateShardMap();
                        await Task.Delay(refused.NextPause(_physicalTreeId, _staleRoutingMapVersion, stale.IsForwardRefusal, deadline - DateTime.UtcNow), cancellationToken);
                    }
                    catch (StaleTreeRoutingException)
                    {
#if LATTICE_DIAG
                        DiagSink.Write($"[DIAG setcore-stale-tree] tree={TreeId} key={key} attempt={setCoreAttempts} elapsedMs={swSetCore.Elapsed.TotalMilliseconds:F0} deadlineRemainMs={(deadline - DateTime.UtcNow).TotalMilliseconds:F0}");
#endif
                        if (DateTime.UtcNow >= deadline) throw;
                        var refusedTreeId = _physicalTreeId;
                        if (!TryInvalidateStaleAlias()) throw;
                        await Task.Delay(refused.NextPause(refusedTreeId, deadline - DateTime.UtcNow), cancellationToken);
                    }
                    catch (ShardActivationTimeoutException)
                    {
                        // Seed-timeout is retriable by construction; absorb
                        // into the existing wall-clock budget with a per-
                        // attempt backoff (mirrors RetryOnStaleRoutingAsync).
                        if (DateTime.UtcNow >= deadline) throw;
                        await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
                    }
                    catch (Exception churnEx) when (ShardActivationRetry.IsTransientSiloChurn(churnEx))
                    {
                        // Target activation's host is restarting, draining,
                        // or has just left the cluster (SiloUnavailableException,
                        // or a forward-to-deactivating rejection); the
                        // directory re-places it on retry, so absorb within
                        // the existing wall-clock budget with a backoff.
                        if (DateTime.UtcNow >= deadline) throw;
                        await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
                    }
                    catch (LatticeSaturatedException opening) when (IsRefusedAtTheDoor(opening))
                    {
                        // As WriteKeyAsync, inlined like the rest of this loop (issue #7015).
                        openingWait ??= WaitForOpeningLeaf(setStartTicks);
                        if (!await openingWait.PauseAsync(openingPauses++, cancellationToken)) throw;
                        LatticeOpeningLeafContext.MarkRepeated();
                    }
                    catch (InvalidOperationException ex)
                    {
#if LATTICE_DIAG
                        DiagSink.Write($"[DIAG setcore-invalid-op] tree={TreeId} key={key} attempt={setCoreAttempts} retried={invalidOpRetried}");
#endif
                        if (invalidOpRetried) throw;
                        if (!TryInvalidateStaleAlias(ex)) throw;
                        invalidOpRetried = true;
                    }
                }
            }
            finally
            {
                LatticeMetrics.SetStageDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(shardStartTicks).TotalMilliseconds,
                    stageTagTree, LatticeMetrics.StageShardTag,
                    StageTagTenant);
            }
#if LATTICE_DIAG
            DiagSink.Write($"[DIAG setcore-exit] tree={TreeId} key={key} attempts={setCoreAttempts} elapsedMs={swSetCore.Elapsed.TotalMilliseconds:F0}");
#endif

            var publishStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                await PublishEventAsync(LatticeTreeEventKind.Set, key);
            }
            finally
            {
                LatticeMetrics.SetStageDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(publishStartTicks).TotalMilliseconds,
                    stageTagTree, LatticeMetrics.StagePublishTag,
                    StageTagTenant);
            }
        }
        finally
        {
            openingWait?.Dispose();
            LatticeMetrics.SetDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(setStartTicks).TotalMilliseconds,
                stageTagTree,
                StageTagTenant);
        }
    }

    /// <inheritdoc />
    public Task SetAsync(string key, byte[] value, TimeSpan ttl, CancellationToken cancellationToken = default) =>
        SetJudgedOnceAsync(key, value, ttl, judgement: null, cancellationToken);

    /// <summary>
    /// The body of <see cref="SetAsync(string, byte[], TimeSpan, CancellationToken)"/>;
    /// see <see cref="SetJudgedOnceAsync(string, byte[], WriteJudgement?, CancellationToken)"/>
    /// for <paramref name="judgement"/>.
    /// </summary>
    private async Task SetJudgedOnceAsync(string key, byte[] value, TimeSpan ttl, WriteJudgement? judgement, CancellationToken cancellationToken)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        ValidateWriteSize(key, value);
        EnforceAdmissionControl();
        await EnforcePointAsync(LatticeOperation.Write, key, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (ttl <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(ttl), "TTL must be positive.");
        var nowUtc = DateTimeOffset.UtcNow;
        if (ttl > DateTimeOffset.MaxValue - nowUtc)
            throw new ArgumentOutOfRangeException(nameof(ttl),
                "TTL is too large - absolute expiry would exceed DateTimeOffset.MaxValue.");
        if (WriteInterceptionActive)
        {
            var outcome = await InterceptWriteOnceAsync(judgement, LatticeOperation.Write, key, value, ttl, cancellationToken);
            if (!outcome.Proceed) return;
            value = outcome.Value;
        }
        cancellationToken.ThrowIfCancellationRequested();
        LatticeTransactionContext.EnsureCurrent();
        StartCompactionReminderEnsure();
        await EnsureMonitorAsync();
        cancellationToken.ThrowIfCancellationRequested();

        // Resolve the absolute expiry on the silo handling this call so
        // per-entry lifetimes are not shifted by client-clock skew.
        var expiresAtTicks = nowUtc.Add(ttl).UtcTicks;

        // Cold path: no idempotency scope, no closure, no helper state-machine.
        if (!LatticeIdempotencyContext.IsActive)
        {
            await SetAsyncTtlCore(key, value, expiresAtTicks, cancellationToken);
        }
        else
        {
            await RunMutationAsync(ct => SetAsyncTtlCore(key, value, expiresAtTicks, ct), cancellationToken);
        }
        await PublishEventAsync(LatticeTreeEventKind.Set, key);
    }

    private Task SetAsyncTtlCore(string key, byte[] value, long expiresAtTicks, CancellationToken cancellationToken)
    {
        return WriteKeyAsync(
            (self: this, key, value, expiresAtTicks),
            static async args =>
            {
                var shard = args.self.GetShardGrain(args.key, await args.self.GetRoutingAsync());
                await shard.SetAsync(args.key, args.value, args.expiresAtTicks);
                return true;
            },
            cancellationToken);
    }

    public Task<bool> SetIfVersionAsync(string key, byte[] value, HybridLogicalClock expectedVersion, CancellationToken cancellationToken = default)
    {
        var outcome = SetIfVersionGatedAsync(key, value, expectedVersion, cancellationToken);
        if (outcome.IsCompletedSuccessfully)
            return outcome.Result == ReplicationConditionalSetOutcome.Applied ? TrueTask : FalseTask;
        return AwaitAppliedAsync(outcome);

        static async Task<bool> AwaitAppliedAsync(Task<ReplicationConditionalSetOutcome> pending) =>
            await pending == ReplicationConditionalSetOutcome.Applied;
    }

    private static readonly Task<bool> TrueTask = Task.FromResult(true);
    private static readonly Task<bool> FalseTask = Task.FromResult(false);

    /// <summary>
    /// The gated body shared by <see cref="SetIfVersionAsync"/> and
    /// <see cref="ApplySetIfVersionAsync"/>: every guard, the access gate, write
    /// interception, and the version-conditioned write. It reports a diversion
    /// by the write interceptor apart from a version miss, which the public
    /// surface folds into the same <see langword="false"/> (issue #5265).
    /// </summary>
    private async Task<ReplicationConditionalSetOutcome> SetIfVersionGatedAsync(string key, byte[] value, HybridLogicalClock expectedVersion, CancellationToken cancellationToken)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        ValidateWriteSize(key, value);
        EnforceAdmissionControl();
        await EnforcePointAsync(LatticeOperation.Write, key, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
        {
            var outcome = await InterceptWriteAsync(LatticeOperation.Write, key, value, ttl: null, cancellationToken);
            if (!outcome.Proceed) return ReplicationConditionalSetOutcome.Diverted;
            value = outcome.Value;
        }
        cancellationToken.ThrowIfCancellationRequested();
        LatticeTransactionContext.EnsureCurrent();
        StartCompactionReminderEnsure();
        await EnsureMonitorAsync();
        cancellationToken.ThrowIfCancellationRequested();
        var applied = LatticeIdempotencyContext.IsActive
            ? await RunMutationAsync(ct => SetIfVersionAsyncCore(key, value, expectedVersion, ct), cancellationToken)
            : await SetIfVersionAsyncCore(key, value, expectedVersion, cancellationToken);
        if (!applied) return ReplicationConditionalSetOutcome.VersionMismatch;
        await PublishEventAsync(LatticeTreeEventKind.Set, key);
        return ReplicationConditionalSetOutcome.Applied;
    }

    private Task<bool> SetIfVersionAsyncCore(string key, byte[] value, HybridLogicalClock expectedVersion, CancellationToken cancellationToken)
    {
        return WriteKeyAsync(
            (self: this, key, value, expectedVersion),
            static async args =>
            {
                var shard = args.self.GetShardGrain(args.key, await args.self.GetRoutingAsync());
                return await shard.SetIfVersionAsync(args.key, args.value, args.expectedVersion);
            },
            cancellationToken);
    }

    public Task<HybridLogicalClock> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, CancellationToken cancellationToken = default) =>
        ApplyCrdtDeltaGuardedAsync(key, mode, deltaBytes, expiresAtTicks: 0, judgement: null, cancellationToken);

    public Task<HybridLogicalClock> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, TimeSpan ttl, CancellationToken cancellationToken = default)
    {
        if (ttl <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(ttl), "TTL must be positive.");
        var nowUtc = DateTimeOffset.UtcNow;
        if (ttl > DateTimeOffset.MaxValue - nowUtc)
            throw new ArgumentOutOfRangeException(nameof(ttl),
                "TTL is too large - absolute expiry would exceed DateTimeOffset.MaxValue.");
        // Resolve the absolute expiry on the silo handling this call so
        // per-entry lifetimes are not shifted by client-clock skew, mirroring
        // SetAsync(key, value, ttl).
        var expiresAtTicks = nowUtc.Add(ttl).UtcTicks;
        return ApplyCrdtDeltaGuardedAsync(key, mode, deltaBytes, expiresAtTicks, judgement: null, cancellationToken);
    }

    /// <summary>
    /// The guarded CRDT apply shared by the public and replication surfaces. A
    /// non-null <paramref name="judgement"/> shares one write-interceptor verdict
    /// across the passes of a single replicated delivery (issue #5285); every
    /// other caller passes <see langword="null"/>, so its delta is judged.
    /// </summary>
    private async Task<HybridLogicalClock> ApplyCrdtDeltaGuardedAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks, WriteJudgement? judgement, CancellationToken cancellationToken)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfCrdtWriteViolatesReplicationMode(mode);
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(deltaBytes);
        ValidateWriteSize(key, deltaBytes);
        EnforceAdmissionControl();
        await EnforcePointAsync(LatticeOperation.CrdtApply, key, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
        {
            var outcome = await InterceptWriteOnceAsync(judgement, LatticeOperation.CrdtApply, key, deltaBytes, ttl: null, cancellationToken);
            if (!outcome.Proceed) return default;
            deltaBytes = outcome.Value;
        }
        cancellationToken.ThrowIfCancellationRequested();
        LatticeTransactionContext.EnsureCurrent();
        StartCompactionReminderEnsure();
        await EnsureMonitorAsync();
        cancellationToken.ThrowIfCancellationRequested();
        var version = LatticeIdempotencyContext.IsActive
            ? await RunMutationAsync(ct => ApplyCrdtDeltaAsyncCore(key, mode, deltaBytes, expiresAtTicks, ct), cancellationToken)
            : await ApplyCrdtDeltaAsyncCore(key, mode, deltaBytes, expiresAtTicks, cancellationToken);
        await PublishEventAsync(LatticeTreeEventKind.Set, key);
        return version;
    }

    private Task<HybridLogicalClock> ApplyCrdtDeltaAsyncCore(string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks, CancellationToken cancellationToken)
    {
        return WriteKeyAsync(
            (self: this, key, mode, deltaBytes, expiresAtTicks),
            static async args =>
            {
                var shard = args.self.GetShardGrain(args.key, await args.self.GetRoutingAsync());
                return await shard.ApplyCrdtDeltaAsync(args.key, args.mode, args.deltaBytes, args.expiresAtTicks);
            },
            cancellationToken);
    }

    /// <inheritdoc />
    public async Task ApplyCrdtDeltaManyAsync(
        List<KeyValuePair<string, byte[]>> deltas,
        LatticeMergeMode mode,
        CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfCrdtWriteViolatesReplicationMode(mode);
        ArgumentNullException.ThrowIfNull(deltas);
        if (mode == LatticeMergeMode.LwwRegister)
        {
            throw new ArgumentException(
                "ApplyCrdtDeltaManyAsync does not accept LatticeMergeMode.LwwRegister; "
                + "use SetManyAsync for LWW writes.",
                nameof(mode));
        }

        {
            var sizeOptions = Options;
            if (sizeOptions.MaxKeyLength is not null || sizeOptions.MaxValueSizeBytes is not null)
            {
                foreach (var entry in deltas)
                {
                    if (entry.Key is not null)
                    {
                        ValidateWriteSize(entry.Key, entry.Value);
                    }
                }
            }
        }

        EnforceAdmissionControl();
        // Enforced as CrdtApply, not Write: the batch must clear the same
        // operation the single-key ApplyCrdtDeltaAsync clears, or batching would
        // silently widen what a caller is authorised to do.
        await EnforceEntryWritesAsync(deltas, null, cancellationToken, LatticeOperation.CrdtApply);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
        {
            deltas = await InterceptEntriesAsync(LatticeOperation.CrdtApply, deltas, atomic: false, cancellationToken);
        }

        cancellationToken.ThrowIfCancellationRequested();
        LatticeTransactionContext.EnsureCurrent();
        StartCompactionReminderEnsure();
        await EnsureMonitorAsync();
        cancellationToken.ThrowIfCancellationRequested();

        if (deltas.Count == 0)
        {
            return;
        }

        await RetryOnStaleRoutingAsync(
            (self: this, deltas, mode),
            static args => args.self.ApplyCrdtDeltaManyAsyncCore(args.deltas, args.mode),
            cancellationToken);

        if (await _eventsGate.IsEnabledAsync(grainFactory, TreeId, Options))
        {
            // Stream provider, stream handle, operation id and metric tags are
            // identical for every entry in the batch, so they are resolved once
            // here rather than re-resolved per entry inside PublishEventAsync.
            var batch = LatticeEventPublisher.CreateBatch(services, Options, TreeId, logger);
            await LatticeEventPublisher.PublishManyAsync(
                batch, LatticeTreeEventKind.Set, deltas, static entry => entry.Key);
        }
    }

    /// <summary>
    /// Routes a CRDT batch: buckets by physical shard and fans out one batched
    /// RPC per shard, mirroring <see cref="SetManyAsyncCore"/>'s shape including
    /// its single-shard fast path (the dominant case, which avoids the bucketing
    /// dictionary and the per-shard list copy entirely).
    /// </summary>
    private async Task ApplyCrdtDeltaManyAsyncCore(List<KeyValuePair<string, byte[]>> deltas, LatticeMergeMode mode)
    {
        var (physicalTreeId, shardMap) = await GetRoutingAsync();

        var physicalShardCount = Math.Max(1, shardMap.GetPhysicalShardIndices().Count);
        if (physicalShardCount == 1)
        {
            // Every delta provably resolves to the one shard, so route the
            // caller's list straight through as the single bucket.
            var soleShard = GetShardGrainByIndex(physicalTreeId, shardMap.Resolve(deltas[0].Key));
            await ShardActivationRetry.RunAsync(() => soleShard.ApplyCrdtDeltaManyAsync(deltas, mode));
            return;
        }

        var expectedPerShard = Math.Max(4, deltas.Count / physicalShardCount);
        var bucketCapacity = Math.Min(expectedPerShard, 256);
        var shardBuckets = ShardFanout.BucketEntries(
            deltas, shardMap, shardMap.GetPhysicalShardIndices(), bucketCapacity);

        var tasks = new List<Task>(shardBuckets.Count);
        foreach (var (shardIdx, bucket) in shardBuckets)
        {
            var shard = GetShardGrainByIndex(physicalTreeId, shardIdx);
            // Per-shard retry wrap: one shard's cold-start seed timeout retries
            // only that shard, not the whole fan-out.
            tasks.Add(ShardActivationRetry.RunAsync(() => shard.ApplyCrdtDeltaManyAsync(bucket, mode)));
        }

        await Task.WhenAll(tasks);
    }

    public async Task<byte[]?> GetOrSetAsync(string key, byte[] value, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        ValidateWriteSize(key, value);
        EnforceAdmissionControl();
        await EnforcePointAsync(LatticeOperation.Write, key, cancellationToken);
        // This verb discloses the stored value on the read-hit path (it returns
        // the pre-existing bytes when the key was already present), so a Write
        // grant alone is not sufficient authority to call it. LatticeOperation is
        // a [Flags] enum whose per-bit grants are independent - a
        // Write-without-Read rule is a first-class, expressible policy - so
        // without this second check a subject explicitly denied Read could use
        // GetOrSet as a read oracle to recover plaintext it may not see.
        //
        // Read is enforced unconditionally here rather than lazily on the
        // read-hit path: deferring it until `existing` is known to be non-null
        // would itself leak, turning the allow/deny outcome into a key-existence
        // oracle for a Write-only subject (absent key -> success, present key ->
        // denial). Enforcing up front makes the denial independent of content.
        //
        // This is deliberately a second, separate enforcement call rather than a
        // combined `Write | Read` operation: rule matching is all-bits
        // (CompiledTree.OperationMatches requires `(ruleOperations & requested)
        // == requested`), so a combined request would demand a *single* rule
        // carrying both bits and would wrongly deny a subject that legitimately
        // holds Write and Read through two separate rules.
        await EnforcePointAsync(LatticeOperation.Read, key, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
        {
            var outcome = await InterceptWriteAsync(LatticeOperation.Write, key, value, ttl: null, cancellationToken);
            if (!outcome.Proceed) return null;
            value = outcome.Value;
        }
        cancellationToken.ThrowIfCancellationRequested();
        LatticeTransactionContext.EnsureCurrent();
        StartCompactionReminderEnsure();
        await EnsureMonitorAsync();
        cancellationToken.ThrowIfCancellationRequested();
        var existing = LatticeIdempotencyContext.IsActive
            ? await RunMutationAsync(ct => GetOrSetAsyncCore(key, value, ct), cancellationToken)
            : await GetOrSetAsyncCore(key, value, cancellationToken);
        // Publish only when a new value was actually written (existing was null).
        if (existing is null) await PublishEventAsync(LatticeTreeEventKind.Set, key);
        return existing;
    }

    private Task<byte[]?> GetOrSetAsyncCore(string key, byte[] value, CancellationToken cancellationToken)
    {
        return WriteKeyAsync(
            (self: this, key, value),
            static async args =>
            {
                var shard = args.self.GetShardGrain(args.key, await args.self.GetRoutingAsync());
                return await shard.GetOrSetAsync(args.key, args.value);
            },
            cancellationToken);
    }

    public Task SetManyAsync(List<KeyValuePair<string, byte[]>> entries, CancellationToken cancellationToken = default) =>
        SetManyDispatchAsync(entries, collector: null, cancellationToken);

    /// <summary>
    /// <see cref="SetManyAsync"/>, and when <paramref name="collector"/> is set, a
    /// saga's prepared batch whose shards report the stamps their leaves bucketed
    /// (<see cref="SetManyPreparedAsync"/>, issue #6900). Every guard, retry and
    /// budget is the same either way.
    /// </summary>
    private async Task SetManyDispatchAsync(
        List<KeyValuePair<string, byte[]>> entries,
        PreparedStampCollector? collector,
        CancellationToken cancellationToken)
    {
        // Taken before anything else so it never travels further down. Honoured
        // only for an atomic-write saga's prepared dispatch (issue #4358).
        var boundPhysicalTreeId = LatticeAtomicBindingContext.Take();
        if (!LatticePreparedContext.Current) boundPhysicalTreeId = null;

        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(entries);
        ValidateEntriesWriteSize(entries);
        EnforceAdmissionControl();
        await EnforceEntryWritesAsync(entries, null, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
            entries = await InterceptEntriesExceptPreparedDeletesAsync(entries, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        LatticeTransactionContext.EnsureCurrent();

        // c2-xxiv envelope + sub-stage attribution: SetManyDuration tracks the caller-visible
        // wall-clock; SetManyStageDuration tagged with stage=
        // (gate|route|bucket|fanout|events) splits the envelope into
        // its constituent spans so the dominant cost on the set-many
        // path can be identified before any structural attempt. The
        // existing shard-side instruments (ShardRootSetManyLocalApply /
        // ShardRootSetManyShadowForward / ShardRootSetManyLeafRpc)
        // continue to attribute the per-shard half; this fills the
        // missing LatticeGrain-side half of the envelope.
        var stageTagTree = StageTagTree;
        var setManyStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            // (#2685) The envelope budget is armed here, before the gate, and
            // measures from the same stamp as SetManyDuration below - so the
            // budget bounds exactly the span an operator sizes it from. Arming
            // it after the gate would be the defect in miniature: the gate is
            // one of the stages that consumes the envelope (4,108.96 ms in the
            // incident, 12,085x its healthy baseline), so a clock started after
            // it cannot see the contribution that pushed the total past the
            // deadline. Null when the budget is unbounded, which is the
            // default, so an existing deployment allocates nothing and behaves
            // exactly as before.
            var envelope = WriteEnvelopeBudget.Start(Options.SetManyEnvelopeBudget, setManyStartTicks);

            var gateStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                StartCompactionReminderEnsure();
                await EnsureMonitorAsync();
            }
            finally
            {
                var gateMilliseconds =
                    System.Diagnostics.Stopwatch.GetElapsedTime(gateStartTicks).TotalMilliseconds;
                envelope?.RecordGate(gateMilliseconds);
                LatticeMetrics.SetManyStageDuration.Record(
                    gateMilliseconds,
                    stageTagTree, LatticeMetrics.StageGateTag,
                    StageTagTenant);
            }
            cancellationToken.ThrowIfCancellationRequested();
            string? movedTo;
            try
            {
                movedTo = await RetryOnStaleRoutingAsync(
                    (self: this, entries, stageTagTree, envelope, boundPhysicalTreeId, collector),
                    static args => args.self.SetManyAsyncCore(args.entries, args.stageTagTree, args.envelope, args.boundPhysicalTreeId, args.collector),
                    cancellationToken);
            }
            catch (LatticeSaturatedException refused) when (refused.UnappliedKeys is not null)
            {
                // Issue #5970: the keys the refusal leaves out landed and will not
                // be re-sent by a caller retrying only the listed ones, so their
                // Set events are published now, before the refusal surfaces.
                await PublishLandedSetEventsAsync(entries, refused.UnappliedKeys);
                throw;
            }
            if (movedTo is not null)
            {
                // The logical tree no longer resolves to the copy the saga's
                // prepared writes are bound to. Placing them on the copy it
                // resolves to now would leave the bound copy without them, so
                // hand the move back to the saga to re-bind (issue #4358).
                throw new StaleTreeRoutingException(
                    logicalTreeId: TreeId,
                    stalePhysicalTreeId: boundPhysicalTreeId!,
                    destinationPhysicalTreeId: movedTo);
            }

            // Publish one Set event per entry. Emitted only after all shard writes
            // have committed so subscribers never observe a Set for a key that
            // failed to persist (we'd have thrown above). Skipped entirely when
            // publishing is disabled to avoid walking the entry list.
            var eventsStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                if (entries.Count > 0 && await _eventsGate.IsEnabledAsync(grainFactory, TreeId, Options))
                {
                    // See ApplyCrdtDeltaManyAsync: batch-invariant publication
                    // state is resolved once rather than once per entry.
                    var batch = LatticeEventPublisher.CreateBatch(services, Options, TreeId, logger);
                    await LatticeEventPublisher.PublishManyAsync(
                        batch, LatticeTreeEventKind.Set, entries, static entry => entry.Key);
                }
            }
            finally
            {
                LatticeMetrics.SetManyStageDuration.Record(
                    System.Diagnostics.Stopwatch.GetElapsedTime(eventsStartTicks).TotalMilliseconds,
                    stageTagTree, LatticeMetrics.StageEventsTag,
                    StageTagTenant);
            }
        }
        finally
        {
            LatticeMetrics.SetManyDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(setManyStartTicks).TotalMilliseconds,
                stageTagTree,
                StageTagTenant);
        }
    }

    /// <summary>
    /// The copy <paramref name="boundPhysicalTreeId"/> mirrors every mutation it
    /// takes into - the destination of an online resize whose source it is - or
    /// <see langword="null"/> when it mirrors nowhere. Asked of the shard the
    /// batch's first key routes to; every shard of a resize source mirrors to the
    /// same destination. A failed probe answers <see langword="null"/>, so the
    /// dispatch is refused as it would be without one. Reached only when a bound
    /// saga's tree has moved off its bound copy.
    /// </summary>
    private async Task<string?> BoundCopyMirrorDestinationAsync(
        string boundPhysicalTreeId, ShardMap shardMap, List<KeyValuePair<string, byte[]>> entries)
    {
        var shardIndex = entries.Count > 0 ? shardMap.Resolve(entries[0].Key) : 0;
        try
        {
            return await GetShardGrainByIndex(boundPhysicalTreeId, shardIndex).GetMirrorDestinationAsync();
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex,
                "Could not ask bound copy {Bound} of tree {TreeId} where it mirrors; refusing the bound dispatch.",
                boundPhysicalTreeId, TreeId);
            return null;
        }
    }

    private async Task<string?> SetManyAsyncCore(
        List<KeyValuePair<string, byte[]>> entries,
        KeyValuePair<string, object?> stageTagTree,
        WriteEnvelopeBudget? envelope,
        string? boundPhysicalTreeId,
        PreparedStampCollector? collector)
    {
        var routeStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        string physicalTreeId;
        ShardMap shardMap;
        try
        {
            (physicalTreeId, shardMap) = await GetRoutingAsync();
            if (!SagaCopyBinding.AdmitsDispatch(boundPhysicalTreeId, physicalTreeId))
            {
                // This activation's cached pair addresses another copy than the
                // one the saga's prepared writes are bound to - typically a pair
                // cached before an alias swap. Re-read the registry row once; if
                // the logical tree really has moved, report where rather than
                // write the batch onto a copy the saga will not commit on
                // (issue #4358).
                (physicalTreeId, shardMap) = await GetRoutingAsync(forceRefresh: true);
                if (!SagaCopyBinding.AdmitsDispatch(boundPhysicalTreeId, physicalTreeId))
                {
                    // The tree really has moved. The batch still belongs on the
                    // bound copy when that copy mirrors into the one the tree
                    // moved to - an online resize's source after its flip - since
                    // its fence admits the saga and it mirrors every prepare, so
                    // the batch lands whole on both copies (issue #4454). The map
                    // addresses the bound copy's shards too: a resize copies its
                    // source's map index for index, and holds every migration
                    // while the source mirrors (#4452).
                    var dispatchCopy = SagaCopyBinding.DispatchCopy(
                        boundPhysicalTreeId,
                        physicalTreeId,
                        await BoundCopyMirrorDestinationAsync(boundPhysicalTreeId!, shardMap, entries));
                    if (dispatchCopy is null)
                    {
                        return physicalTreeId;
                    }

                    physicalTreeId = dispatchCopy;
                }
            }
        }
        finally
        {
            var routeMilliseconds =
                System.Diagnostics.Stopwatch.GetElapsedTime(routeStartTicks).TotalMilliseconds;
            envelope?.RecordRoute(routeMilliseconds);
            LatticeMetrics.SetManyStageDuration.Record(
                routeMilliseconds,
                stageTagTree, LatticeMetrics.StageRouteTag,
                StageTagTenant);
        }

        // The shards of the bound copy are told the batch is addressed to them
        // by the saga bound to them: a copy an online resize has fenced still
        // takes it, and mirrors it to the resize's destination, rather than
        // leaving the batch on some of its shards only (issue #4369).
        using var binding = boundPhysicalTreeId is null ? null : LatticeAtomicBindingContext.With(boundPhysicalTreeId);

        // A second dispatch of the batch - this method re-run by the stale-routing
        // retry - may leave the saga's keys bucketed on shards it no longer reaches,
        // so its stamps are not reported (issue #6900).
        collector?.BeginDispatch(physicalTreeId);

        // Group entries by shard. Pre-size each bucket to the expected
        // shard-fair fraction of the batch, capped at 256 to bound
        // over-allocation for tiny shards / huge batches (see PR #210 for
        // the canonical bounded pre-size shape). Eliminates the 0→N
        // AddWithResize cascade that previously dominated bulk-write
        // allocations.

        var bucketStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        ShardFanoutBuckets<KeyValuePair<string, byte[]>> shardBuckets = default;
        List<KeyValuePair<string, byte[]>>? singleShardEntries = null;
        int singleShardIdx = 0;
        try
        {
            var physicalShardCount = Math.Max(1, shardMap.GetPhysicalShardIndices().Count);
            if (physicalShardCount == 1 && entries.Count > 0)
            {
                // Single physical shard: every entry provably resolves to the
                // one shard, so skip the shard-bucketing dictionary and its
                // per-shard bucket list (which copies every entry) entirely and
                // route the caller's entry list straight through as the single
                // bucket. SetManyAsync only iterates `entries` read-only after
                // the fan-out (the post-commit event publication), so reusing it
                // is safe. Resolve one representative key for the physical shard
                // index (all keys resolve identically under a one-shard map).
                // This is the dominant case for a single-shard tree and removes
                // the Dictionary<int, List<KeyValuePair>> plus the whole-batch
                // per-shard List copy from the bulk-write hot path.
                singleShardIdx = shardMap.Resolve(entries[0].Key);
                singleShardEntries = entries;
            }
            else
            {
                var expectedPerShard = Math.Max(4, entries.Count / physicalShardCount);
                var bucketCapacity = Math.Min(expectedPerShard, 256);
                shardBuckets = ShardFanout.BucketEntries(
                    entries, shardMap, shardMap.GetPhysicalShardIndices(), bucketCapacity);
            }
        }
        finally
        {
            var bucketMilliseconds =
                System.Diagnostics.Stopwatch.GetElapsedTime(bucketStartTicks).TotalMilliseconds;
            envelope?.RecordBucket(bucketMilliseconds);
            LatticeMetrics.SetManyStageDuration.Record(
                bucketMilliseconds,
                stageTagTree, LatticeMetrics.StageBucketTag,
                StageTagTenant);
        }

        // Fan out writes in parallel per shard.
        //
        // (#2685) Each branch resolves its own wait below. They differ
        // deliberately: SetManyFanOutBudget bounds the slowest of SEVERAL
        // branches and is documented as not consulted by a single-shard batch,
        // whereas the envelope bounds the whole call and so applies to every
        // shape of batch write - a single-shard tree has an envelope even
        // though it has no slowest branch.
        var fanoutStartTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            if (singleShardEntries != null)
            {
                // Single-shard fast path: one write, no per-call List<Task> and
                // no Task.WhenAll wrapper. Mirrors the bucketing skip above.
                // There is no sibling branch to fail fast against, so this path
                // takes the unwrapped call and allocates no fault signal.
                //
                // (#2685) It is bounded by the ENVELOPE budget only. Before that
                // budget existed this path had no bound of any kind, so a
                // single-shard tree - the dominant shape, and the one this skip
                // exists for - could not have its batch writes bounded at all.
                // That is where the 26,709.17 ms fan-out in the incident ran.
                // SetManyFanOutBudget is deliberately still not consulted here:
                // it bounds branch dispersion, which a one-branch write does not
                // have, and that carve-out is its documented contract.
                var singleWait = WriteEnvelopeBudget.ResolveFanOutWait(
                    envelope, Timeout.InfiniteTimeSpan);
                var shard = GetShardGrainByIndex(physicalTreeId, singleShardIdx);
                var single = ShardActivationRetry.RunSetManyAsync(shard, singleShardEntries, collector);

                if (!singleWait.IsArmed)
                {
                    await single;
                }
                else
                {
                    try
                    {
                        await single.WaitAsync(singleWait.Duration);
                    }
                    catch (TimeoutException ex) when (ReferenceEquals(single.Exception?.InnerException, ex))
                    {
                        // WaitAsync forwards a callee's timeout as the same
                        // exception instance. Match it exactly so a fault that
                        // races after the local deadline remains an envelope refusal.
                        await single;
                    }
                    catch (TimeoutException)
                    {
                        // Same abandonment contract as the multi-shard branch:
                        // the write is deliberately NOT cancelled, so a branch
                        // that would have committed still commits and the
                        // durable outcome is the one the unbounded wait
                        // produced. Only the caller's wait is shortened. The
                        // fault is observed so an abandoned write cannot
                        // resurface as an unobserved task exception and tear
                        // down the silo.
                        ObserveInBackground(single);
                        ReportAbandonedSingleShardSettlement(single, singleShardIdx, singleWait.Duration);
                        throw CreateFanOutRefusal(
                            envelope,
                            singleWait,
                            shardCount: 1,
                            DescribeOutstandingSingleShard(singleShardIdx));
                    }
                }
            }
            else
            {
                // (#3348) Fail-fast fan-out. Task.WhenAll observes every branch
                // before it surfaces anything, so a batch that a single branch
                // had already doomed still paid the slowest branch - the
                // scatter-gather tail this path is measured on. Once one branch
                // faults the call can only fail, and SetManyAsync is not atomic,
                // so the partially-applied outcome is identical whether the
                // caller is told now or 90 seconds from now. Tell it now.
                var firstFault = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                var tasks = new List<Task>(shardBuckets.Count);
                foreach (var (shardIdx, bucket) in shardBuckets)
                {
                    var shard = GetShardGrainByIndex(physicalTreeId, shardIdx);
                    tasks.Add(WriteToShardAsync(shard, bucket, firstFault, collector));
                }

                var all = Task.WhenAll(tasks);

                // (#3348) The fan-out is also time-bounded. The fail-fast race
                // above covers a branch that FAULTS; this covers one that is
                // merely slow, which is the case #3348 actually measured. There
                // the distribution split rather than shifted - going from four
                // silos to eight the per-branch median IMPROVED 7.7x to 386 ms
                // while the p99 degraded 11x to 94 s - and because this fan-out
                // awaited every branch, its duration tracked the p99 rather
                // than the median. Nothing downstream had got slower; the only
                // limit on a batch write was its slowest branch, and that is
                // unbounded. Bounding it is what stops a rare 94 s branch
                // becoming the cost of every batch.
                var fanOutWait = WriteEnvelopeBudget.ResolveFanOutWait(
                    envelope, Options.SetManyFanOutBudget);
                var budget = fanOutWait.Duration;
                var race = Task.WhenAny(all, firstFault.Task);

                Task settled;
                if (!fanOutWait.IsArmed)
                {
                    settled = await race;
                }
                else
                {
                    try
                    {
                        // Task.WhenAny never faults, so WaitAsync here can only
                        // ever surface the budget expiring.
                        settled = await race.WaitAsync(budget);
                    }
                    catch (TimeoutException)
                    {
                        // Identical abandonment contract to the fault path
                        // below: the in-flight siblings are deliberately NOT
                        // cancelled, so every branch that would have committed
                        // still commits and the durable outcome is byte-for-byte
                        // the one the unbounded wait produced. Only the caller's
                        // wait is shortened. Their faults are observed so an
                        // abandoned branch cannot resurface as an unobserved
                        // task exception and tear down the silo.
                        ObserveInBackground(all);
                        ObserveInBackground(firstFault.Task);

                        // LatticeSaturatedException, not TimeoutException: this
                        // is back-pressure and carries that contract (back off,
                        // then retry). The source discriminator marks it as one
                        // of the seams an automatic retry would amplify, so the
                        // write-path retry filter leaves it alone rather than
                        // re-fanning the whole batch into a tree that is already
                        // failing to settle. It lists the keys of every branch
                        // that had not confirmed (issue #5970).
                        //
                        // (#5095) The refusal also names the shards whose
                        // branches had not settled, and reports how each of
                        // them eventually settles, so a stalled shard is
                        // attributable rather than invisible.
                        throw RefuseUnsettledFanOut(envelope, fanOutWait, all, shardBuckets, tasks, entries.Count, boundPhysicalTreeId);
                    }
                }

                if (settled != all
                    && firstFault.Task.Exception?.InnerException is { } fault
                    && (IsRepeatedAfterRefusal(fault) || IsFullShard(fault)))
                {
                    // Issue #7093. This fault does not reach the caller: the batch is
                    // sent again and can succeed. A branch of this attempt that is
                    // still under way would then be stamped on arrival, above writes
                    // acknowledged since. So wait for the branches, within what is
                    // left of the same bound, and refuse the batch if that runs out.
                    //
                    // Issue #7068. A full shard refuses at once, and the caller sends the
                    // batch again. Without the wait each repeat would put one more batch
                    // on a slow shard beside it.
                    try
                    {
                        settled = await Task.WhenAny(all).WaitAsync(RemainingFanOutWait(fanOutWait, fanoutStartTicks));
                    }
                    catch (TimeoutException)
                    {
                        ObserveInBackground(all);
                        throw RefuseUnsettledFanOut(envelope, fanOutWait, all, shardBuckets, tasks, entries.Count, boundPhysicalTreeId);
                    }
                }

                if (settled != all)
                {
                    // Deliberately NOT cancelling the in-flight siblings. They
                    // would have committed had we waited, so letting them run
                    // leaves the durable outcome byte-identical to the previous
                    // behaviour and confines this change to when the caller
                    // learns. Their faults are observed so an abandoned branch
                    // never resurfaces as an unobserved task exception.
                    ObserveInBackground(all);

                    // Rethrows the first branch fault with its own type intact,
                    // which the saturation back-pressure contract depends on. A
                    // saturation refusal is re-raised listing the keys that may
                    // not have landed (issue #5970).
                    try
                    {
                        await firstFault.Task;
                    }
                    catch (LatticeSaturatedException refused) when (
                        AttributeFanOutRefusal(refused, shardBuckets, tasks, entries.Count, boundPhysicalTreeId) is { } attributed)
                    {
                        throw attributed;
                    }
                }

                // `all` won the race, which includes the case where every
                // branch - fault and all - had already completed before the
                // race was even evaluated, because WhenAny resolves an
                // already-settled pair in argument order. The signal may
                // therefore be faulted and about to be dropped unobserved, so
                // observe it before awaiting the aggregate that will rethrow.
                ObserveInBackground(firstFault.Task);
                try
                {
                    await (all.IsCompletedSuccessfully ? all : FaultForCaller(all, tasks));
                }
                catch (LatticeSaturatedException refused) when (
                    AttributeFanOutRefusal(refused, shardBuckets, tasks, entries.Count, boundPhysicalTreeId) is { } attributed)
                {
                    throw attributed;
                }
            }
        }
        finally
        {
            var fanOutMilliseconds =
                System.Diagnostics.Stopwatch.GetElapsedTime(fanoutStartTicks).TotalMilliseconds;
            envelope?.RecordFanOut(fanOutMilliseconds);
            LatticeMetrics.SetManyStageDuration.Record(
                fanOutMilliseconds,
                stageTagTree, LatticeMetrics.StageFanOutTag,
                StageTagTenant);
        }

        return null;

        static async Task WriteToShardAsync(
            IShardRootGrain shard,
            List<KeyValuePair<string, byte[]>> entries,
            TaskCompletionSource firstFault,
            PreparedStampCollector? collector)
        {
            try
            {
                // Per-shard ShardActivationRetry wrap: a single shard's cold-start
                // seed-timeout retries only that shard, not the whole fan-out.
                // Issue #5970: a retry re-sends only the keys the refused attempt
                // reported unapplied.
                await ShardActivationRetry.RunSetManyAsync(shard, entries, collector);
            }
            catch (Exception ex)
            {
                // First fault wins; later ones are still observed through `all`.
                firstFault.TrySetException(ex);
                throw;
            }
        }
    }

    /// <summary>
    /// Builds the back-pressure refusal for a batch write whose fan-out did not
    /// settle inside the bound that applied to it, attributed to whichever bound
    /// actually fired.
    /// <para>
    /// The attribution is the point (#2685). A fan-out refused because the
    /// <em>envelope</em> ran out is not a slow fan-out, and reporting it as one
    /// sends the investigation to the wrong stage: the incident behind that
    /// issue had a healthy-looking 26,709.17 ms fan-out and a
    /// <c>gate</c> that had degraded 12,085x to 4,108.96 ms, summing to
    /// 30,818 ms against a 30,000 ms response timeout with neither stage
    /// breaching alone. An envelope refusal therefore carries its own saturation
    /// source and the per-stage breakdown, so the next occurrence names the
    /// stage that moved instead of the stage that is merely largest.
    /// </para>
    /// </summary>
    /// <param name="envelope">The write's envelope budget, if one applies.</param>
    /// <param name="fanOutWait">The bound that fired.</param>
    /// <param name="shardCount">The number of shard branches in the fan-out.</param>
    /// <param name="outstanding">
    /// A description of the shard branches that had not settled when the bound
    /// fired, from <see cref="DescribeOutstandingFanOutShards"/> (#5095).
    /// </param>
    private LatticeSaturatedException CreateFanOutRefusal(
        WriteEnvelopeBudget? envelope,
        FanOutWait fanOutWait,
        int shardCount,
        string outstanding)
    {
        var source = fanOutWait.BoundByEnvelope && envelope is not null
            ? LatticeSaturationSource.SetManyEnvelope
            : LatticeSaturationSource.SetManyFanOut;
        LatticeMetrics.RecordSaturationRefusal(TreeId, source);

        var message = source == LatticeSaturationSource.SetManyEnvelope
            ? $"Batch write to tree '{TreeId}' refused: the whole write did not complete within the "
                + $"configured LatticeOptions.SetManyEnvelopeBudget ({envelope!.Budget}); the per-shard "
                + $"fan-out across {shardCount} shard(s) was still outstanding with "
                + $"{fanOutWait.Duration} of the envelope left for it ({outstanding}). Stage breakdown: "
                + $"{envelope.Describe()}. No single stage need have breached the budget on its own - "
                + "the stages sum against it. Already-committed shards are retained (a batch write is "
                + "not atomic across shards). Retry after a backoff."
            : $"Batch write to tree '{TreeId}' refused: the per-shard fan-out across "
                + $"{shardCount} shard(s) did not settle within the configured "
                + $"LatticeOptions.SetManyFanOutBudget ({fanOutWait.Duration}); {outstanding}. "
                + "Already-committed shards are retained (a batch write "
                + "is not atomic across shards). Retry after a backoff.";

        return new LatticeSaturatedException(message, TreeId, source);
    }

    /// <summary>
    /// Observes a fan-out task the caller has stopped awaiting - either the
    /// abandoned aggregate or the first-fault signal that lost its race - so a
    /// dropped fault cannot surface later as an unobserved task exception and
    /// tear down the process.
    /// </summary>
    private static void ObserveInBackground(Task task)
    {
        if (task.IsCompleted)
        {
            _ = task.Exception;
            return;
        }

        _ = task.ContinueWith(
            static t => _ = t.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted
                | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    public async Task<IReadOnlyList<string>> SetManyWherePredicateAsync(
        List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(entries);
        // The conditional batch is a locally-authored write like SetManyAsync,
        // so it takes the same write-size bounds and admission caps; skipping
        // them let a caller bypass both by adding a predicate.
        ValidateEntriesWriteSize(entries);
        EnforceAdmissionControl();
        await EnforceEntryWritesAsync(entries, null, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
            entries = await InterceptEntriesAsync(LatticeOperation.Write, entries, atomic: false, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        LatticeTransactionContext.EnsureCurrent();

        // Caller-visible envelope of the conditional batched write, the
        // counterpart of SetManyDuration: it spans the same gate / route /
        // fan-out / events work, so the operation=set_many_where_predicate
        // arm of the shard-side instruments has an envelope to compare with.
        var stageTagTree = StageTagTree;
        var startTicks = System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            StartCompactionReminderEnsure();
            await EnsureMonitorAsync();
            cancellationToken.ThrowIfCancellationRequested();

            if (entries.Count == 0) return Array.Empty<string>();

            var written = await RetryOnStaleRoutingAsync(
                (self: this, entries, predicate),
                static args => args.self.SetManyWhereAsyncCore(args.entries, args.predicate),
                cancellationToken);

            // Publish one Set event per actually-written key, after all shard
            // writes have committed, mirroring SetManyAsync's post-commit
            // publication but scoped to the guarded-in subset.
            if (written.Count > 0 && await _eventsGate.IsEnabledAsync(grainFactory, TreeId, Options))
            {
                // See ApplyCrdtDeltaManyAsync: batch-invariant publication state is
                // resolved once rather than once per written key.
                var batch = LatticeEventPublisher.CreateBatch(services, Options, TreeId, logger);
                await LatticeEventPublisher.PublishManyAsync(
                    batch, LatticeTreeEventKind.Set, written, static key => key);
            }

            return written;
        }
        finally
        {
            LatticeMetrics.SetManyWherePredicateDuration.Record(
                System.Diagnostics.Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds,
                stageTagTree,
                StageTagTenant);
        }
    }

    private async Task<IReadOnlyList<string>> SetManyWhereAsyncCore(
        List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate)
    {
        var (physicalTreeId, shardMap) = await GetRoutingAsync();

        // Group entries by shard, pre-sizing each bucket to the shard-fair
        // fraction of the batch (capped at 256) - same bounded pre-size shape
        // as SetManyAsyncCore.
        var physicalShardCount = Math.Max(1, shardMap.GetPhysicalShardIndices().Count);
        var expectedPerShard = Math.Max(4, entries.Count / physicalShardCount);
        var bucketCapacity = Math.Min(expectedPerShard, 256);
        var shardBuckets = ShardFanout.BucketEntries(
            entries, shardMap, shardMap.GetPhysicalShardIndices(), bucketCapacity);

        // Fan out the conditional writes per shard and collect each shard's
        // written-key set.
        var tasks = new Task<IReadOnlyList<string>>[shardBuckets.Count];
        var t = 0;
        foreach (var (shardIdx, bucket) in shardBuckets)
        {
            var shard = GetShardGrainByIndex(physicalTreeId, shardIdx);
            tasks[t++] = WriteToShardAsync(shard, bucket, predicate);
        }
        var all = Task.WhenAll(tasks);
        IReadOnlyList<string>[] perShard;
        try
        {
            perShard = await all;
        }
        catch
        {
            await FaultForCaller(all, tasks);
            throw;
        }

        var total = 0;
        for (int i = 0; i < perShard.Length; i++)
            total += perShard[i].Count;
        if (total == 0)
            return Array.Empty<string>();

        var aggregated = new List<string>(total);
        for (int i = 0; i < perShard.Length; i++)
        {
            var keys = perShard[i];
            for (int k = 0; k < keys.Count; k++)
                aggregated.Add(keys[k]);
        }
        return aggregated;

        static async Task<IReadOnlyList<string>> WriteToShardAsync(
            IShardRootGrain shard,
            List<KeyValuePair<string, byte[]>> entries,
            LatticePredicateNode predicate)
        {
            return await ShardActivationRetry.RunAsync(
                () => shard.SetManyWherePredicateAsync(entries, predicate));
        }
    }

    /// <summary>
    /// Atomic multi-key write. Activates a dedicated
    /// <see cref="IAtomicWriteGrain"/> keyed by <c>{treeId}/{operationId}</c>
    /// and awaits saga completion. Duplicate-key and null-value validation is
    /// done inside the saga grain; no routing is needed here because the saga
    /// itself calls back through <see cref="ILattice"/> for each write.
    /// </summary>
    public async Task SetManyAtomicAsync(List<KeyValuePair<string, byte[]>> entries, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(entries);
        cancellationToken.ThrowIfCancellationRequested();
        if (entries.Count == 0) return;

        // The saga applies each leg under the prepared scope, which bypasses
        // admission control by design, so the public entry is the only place
        // the write-size bounds and admission caps can be applied - and the only
        // place an oversized leg can be refused before the saga starts.
        ValidateEntriesWriteSize(entries);
        EnforceAdmissionControl();
        await EnforceEntryWritesAsync(entries, null, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
            entries = await InterceptEntriesAsync(LatticeOperation.Write, entries, atomic: true, cancellationToken);
        var operationId = Guid.NewGuid().ToString("N");
        var saga = grainFactory.GetGrain<IAtomicWriteGrain>($"{TreeId}/{operationId}");
#if LATTICE_DIAG
        var swSetMany = System.Diagnostics.Stopwatch.StartNew();
        DiagSink.Write($"[DIAG setmanyatomic-enter] tree={TreeId} op={operationId} entriesCount={entries.Count}");
        try
        {
            await RunSagaCallAsync(
                () => saga.ExecuteAsync(TreeId, entries),
                cancellationToken);
            DiagSink.Write($"[DIAG setmanyatomic-exit] tree={TreeId} op={operationId} entriesCount={entries.Count} elapsedMs={swSetMany.Elapsed.TotalMilliseconds:F0}");
        }
        catch (Exception ex)
        {
            DiagSink.Write($"[DIAG setmanyatomic-throw] tree={TreeId} op={operationId} entriesCount={entries.Count} elapsedMs={swSetMany.Elapsed.TotalMilliseconds:F0} ex={ex.GetType().Name} msg={ex.Message.Replace(System.Environment.NewLine, " | ")}");
            throw;
        }
#else
        await RunSagaCallAsync(
            () => saga.ExecuteAsync(TreeId, entries),
            cancellationToken);
#endif
    }

    /// <summary>
    /// Caller-supplied idempotency-key overload. Validates the
    /// <paramref name="operationId"/> shape, then dispatches to the saga
    /// grain keyed by <c>{TreeId}/{operationId}</c>. Resubmissions with
    /// the same id re-attach to the original saga and inherit its
    /// completion outcome.
    /// </summary>
    public async Task SetManyAtomicAsync(
        List<KeyValuePair<string, byte[]>> entries,
        string operationId,
        CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(entries);
        ValidateOperationId(operationId);
        cancellationToken.ThrowIfCancellationRequested();
        if (entries.Count == 0) return;

        ValidateEntriesWriteSize(entries);
        EnforceAdmissionControl();
        await EnforceEntryWritesAsync(entries, null, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
            entries = await InterceptEntriesAsync(LatticeOperation.Write, entries, atomic: true, cancellationToken);
        var saga = grainFactory.GetGrain<IAtomicWriteGrain>($"{TreeId}/{operationId}");
#if LATTICE_DIAG
        var swSetMany = System.Diagnostics.Stopwatch.StartNew();
        DiagSink.Write($"[DIAG setmanyatomic-enter] tree={TreeId} op={operationId} entriesCount={entries.Count} idempotent=true");
        try
        {
            await RunSagaCallAsync(
                () => saga.ExecuteAsync(TreeId, entries),
                cancellationToken);
            DiagSink.Write($"[DIAG setmanyatomic-exit] tree={TreeId} op={operationId} entriesCount={entries.Count} elapsedMs={swSetMany.Elapsed.TotalMilliseconds:F0}");
        }
        catch (Exception ex)
        {
            DiagSink.Write($"[DIAG setmanyatomic-throw] tree={TreeId} op={operationId} entriesCount={entries.Count} elapsedMs={swSetMany.Elapsed.TotalMilliseconds:F0} ex={ex.GetType().Name} msg={ex.Message.Replace(System.Environment.NewLine, " | ")}");
            throw;
        }
#else
        await RunSagaCallAsync(
            () => saga.ExecuteAsync(TreeId, entries),
            cancellationToken);
#endif
    }

    private static void ValidateOperationId(string operationId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        if (operationId.Contains('/'))
            throw new ArgumentException(
                "operationId must not contain '/' (reserved as the grain-key separator).",
                nameof(operationId));
    }

    /// <summary>
    /// Mixed atomic bulk write: unions <paramref name="upserts"/> and
    /// <paramref name="deletes"/> into a single atomic batch carrying a
    /// parallel per-entry delete (tombstone) channel, then dispatches to the
    /// saga grain keyed by <c>{TreeId}/{operationId}</c>. The delete keys ride
    /// the same saga terminal as the upserts, so a re-key retraction (upsert at
    /// the new key, delete at the old key) flips atomically.
    /// </summary>
    public async Task SetManyAtomicAsync(
        List<KeyValuePair<string, byte[]>> upserts,
        IReadOnlyList<string> deletes,
        string operationId,
        CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(upserts);
        ArgumentNullException.ThrowIfNull(deletes);
        ValidateOperationId(operationId);
        cancellationToken.ThrowIfCancellationRequested();
        if (upserts.Count == 0 && deletes.Count == 0) return;

        // Deletes can only shrink the tree, so - like DeleteAsync - a
        // delete-only batch is not admission-checked and stays admitted at the
        // cap; any upsert leg takes the same bounds and caps as SetManyAsync.
        if (upserts.Count > 0)
        {
            ValidateEntriesWriteSize(upserts);
            EnforceAdmissionControl();
        }

        // Authorize every leg up front: upserts as Write, deletes as Delete. Any
        // denied key throws before the batch is unioned or dispatched, so the
        // atomic saga never sees a partially authorized batch and nothing persists.
        await EnforceEntryWritesAsync(upserts, null, cancellationToken);
        if (deletes.Count > 0)
            await EnforceManyPointsAsync(LatticeOperation.Delete, deletes, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
            upserts = await InterceptEntriesAsync(LatticeOperation.Write, upserts, atomic: true, cancellationToken);

        // Union the upserts and deletes into a single batch with a parallel
        // per-entry delete flag. Upserts keep their flag false; deletes carry
        // an empty (non-null) value buffer and a true flag so the leaf stages a
        // tombstone. When there are no deletes the delete channel stays null,
        // keeping the dispatch byte-identical to the upsert-only overload.
        var entries = new List<KeyValuePair<string, byte[]>>(upserts.Count + deletes.Count);
        entries.AddRange(upserts);
        List<bool>? entryDeletes = null;
        if (deletes.Count > 0)
        {
            entryDeletes = new List<bool>(entries.Capacity);
            for (var i = 0; i < upserts.Count; i++) entryDeletes.Add(false);
            foreach (var key in deletes)
            {
                entries.Add(new KeyValuePair<string, byte[]>(key, Array.Empty<byte>()));
                entryDeletes.Add(true);
            }
        }

        var saga = grainFactory.GetGrain<IAtomicWriteGrain>($"{TreeId}/{operationId}");
        await RunSagaCallAsync(
            () => saga.ExecuteAsync(TreeId, entries, entryDeletes),
            cancellationToken);
    }

    /// <summary>
    /// Guarded atomic multi-key write. Activates a dedicated
    /// <see cref="IAtomicWriteGrain"/> and awaits its guarded saga, which
    /// commits all-or-nothing only if every key's pre-saga value satisfies
    /// <paramref name="predicate"/>. Returns the terminal outcome rather than
    /// throwing on a precondition miss.
    /// </summary>
    public async Task<AtomicWriteOutcome> SetManyAtomicWhereAsync(
        List<KeyValuePair<string, byte[]>> entries,
        LatticePredicateNode predicate,
        CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(entries);
        cancellationToken.ThrowIfCancellationRequested();
        if (entries.Count == 0) return AtomicWriteOutcome.Committed;

        // Checked before the precondition, as SetManyWherePredicateAsync does: a
        // guarded saga that aborts on a precondition miss never writes a leg, so
        // an oversized leg would otherwise go unreported.
        ValidateEntriesWriteSize(entries);
        EnforceAdmissionControl();
        await EnforceEntryWritesAsync(entries, null, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
            entries = await InterceptEntriesAsync(LatticeOperation.Write, entries, atomic: true, cancellationToken);
        var operationId = Guid.NewGuid().ToString("N");
        var saga = grainFactory.GetGrain<IAtomicWriteGrain>($"{TreeId}/{operationId}");
        return await RunSagaCallAsync(
            () => saga.ExecuteGuardedAsync(TreeId, entries, predicate),
            cancellationToken);
    }

    /// <summary>
    /// Caller-supplied idempotency-key overload of the guarded atomic write.
    /// Re-submitting with the same <paramref name="operationId"/> re-attaches
    /// to the original saga and returns its memoized outcome.
    /// </summary>
    public async Task<AtomicWriteOutcome> SetManyAtomicWhereAsync(
        List<KeyValuePair<string, byte[]>> entries,
        LatticePredicateNode predicate,
        string operationId,
        CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(entries);
        ValidateOperationId(operationId);
        cancellationToken.ThrowIfCancellationRequested();
        if (entries.Count == 0) return AtomicWriteOutcome.Committed;

        ValidateEntriesWriteSize(entries);
        EnforceAdmissionControl();
        await EnforceEntryWritesAsync(entries, null, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (WriteInterceptionActive)
            entries = await InterceptEntriesAsync(LatticeOperation.Write, entries, atomic: true, cancellationToken);
        var saga = grainFactory.GetGrain<IAtomicWriteGrain>($"{TreeId}/{operationId}");
        return await RunSagaCallAsync(
            () => saga.ExecuteGuardedAsync(TreeId, entries, predicate),
            cancellationToken);
    }

    /// <summary>
    /// Runs one atomic-write saga call - with the same transient retries every
    /// <see cref="ShardActivationRetry"/> caller gets - under a decide-by
    /// deadline (<see cref="LatticeSagaDecisionDeadlineContext"/>) derived from
    /// this silo's response timeout and taken once, before the first attempt.
    /// <para>
    /// The retries can outlast the caller: a saga call that fails on a
    /// restarting silo after most of the response timeout is re-issued after a
    /// backoff, by which point the caller has timed out and may already have
    /// written the same keys again. Without a deadline the re-issued saga then
    /// commits and its batch becomes visible over those newer writes; with one,
    /// a saga that reaches its commit decision too late rolls the batch back.
    /// </para>
    /// </summary>
    private async Task RunSagaCallAsync(Func<Task> call, CancellationToken cancellationToken)
    {
        using (LatticeSagaDecisionDeadlineContext.With(SagaDecisionDeadline()))
        {
            await ShardActivationRetry.RunAsync(call, cancellationToken);
        }
    }

    /// <inheritdoc cref="RunSagaCallAsync(Func{Task}, CancellationToken)"/>
    private async Task<T> RunSagaCallAsync<T>(Func<Task<T>> call, CancellationToken cancellationToken)
    {
        using (LatticeSagaDecisionDeadlineContext.With(SagaDecisionDeadline()))
        {
            return await ShardActivationRetry.RunAsync(call, cancellationToken);
        }
    }

    /// <summary>
    /// The decide-by deadline, in UTC ticks, for a saga call issued now: this
    /// silo's response timeout, less a margin for the time the caller's request
    /// spent reaching this grain. <c>0</c> (no deadline) when the silo has no
    /// finite response timeout.
    /// </summary>
    private long SagaDecisionDeadline()
    {
        var responseTimeout = services.GetService<IOptions<SiloMessagingOptions>>()?.Value.ResponseTimeout
            ?? new SiloMessagingOptions().ResponseTimeout;
        return LatticeSagaDecisionDeadlineContext.DeadlineFor(responseTimeout, DateTime.UtcNow);
    }

    public Task<bool> DeleteAsync(string key, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(key);
        var enforce = EnforcePointAsync(LatticeOperation.Delete, key, cancellationToken);
        if (!enforce.IsCompletedSuccessfully)
            return DeleteEnforcedSlowAsync(enforce, key, cancellationToken);
        enforce.GetAwaiter().GetResult();
        var admit = ThrowIfWriteNotAdmittedAsync(cancellationToken);
        if (!admit.IsCompletedSuccessfully)
            return DeleteAdmitThenDeleteAsync(admit, key, cancellationToken);
        admit.GetAwaiter().GetResult();
        return LatticeIdempotencyContext.IsActive
            ? RunMutationAsync(ct => DeleteRegisteredAsync(key, ct), cancellationToken)
            : DeleteRegisteredAsync(key, cancellationToken);
    }

    private async Task<bool> DeleteEnforcedSlowAsync(ValueTask enforce, string key, CancellationToken cancellationToken)
    {
        await enforce;

        // Admission runs behind enforcement; see SetEnforcedSlowAsync.
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        return LatticeIdempotencyContext.IsActive
            ? await RunMutationAsync(ct => DeleteRegisteredAsync(key, ct), cancellationToken)
            : await DeleteRegisteredAsync(key, cancellationToken);
    }

    /// <summary>
    /// Runs a caller-originated single-key delete, short-circuiting to the
    /// documented no-op when the tree carries no catalogue registration.
    /// </summary>
    /// <remarks>
    /// Retracting a key from a tree that was never created is documented to report
    /// "nothing was deleted", and must stay side-effect free: routing into the
    /// shard root would lazily register the tree (a durable catalogue row plus a
    /// full shard configuration) as a side-effect of an operation reporting that
    /// there was nothing to do. The probe sits behind the delete gate that every
    /// public entry point applies, so a caller who may not delete is still denied
    /// rather than quietly told the key was absent. The
    /// <see cref="ISystemLattice"/> bypass deliberately does not go through here:
    /// internal trees are not catalogue-registered at all.
    /// <para>
    /// Once the memo is warm this is a plain branch that tail-calls the core, so a
    /// steady-state delete allocates exactly what it did before the probe existed.
    /// </para>
    /// </remarks>
    private Task<bool> DeleteRegisteredAsync(string key, CancellationToken cancellationToken) =>
        _registrationObserved
            ? DeleteAsyncCore(key, cancellationToken)
            : DeleteRegisteredSlowAsync(key, cancellationToken);

    private async Task<bool> DeleteRegisteredSlowAsync(string key, CancellationToken cancellationToken) =>
        await IsTreeRegisteredAsync() && await DeleteAsyncCore(key, cancellationToken);

    async Task<bool> ISystemLattice.DeleteAsync(string key, CancellationToken cancellationToken)
    {
        EnsureInternalOrigin(LatticeOperation.Delete);
        using var _ = LatticeSystemTreeBoundary.Enter();
        return await DeleteAsyncCore(key, cancellationToken);
    }

    private async Task<bool> DeleteAsyncCore(string key, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(key);
        cancellationToken.ThrowIfCancellationRequested();

        LatticeTransactionContext.EnsureCurrent();
        StartCompactionReminderEnsure();
        cancellationToken.ThrowIfCancellationRequested();
        var existed = await WriteKeyAsync(
            (self: this, key),
            static async args =>
            {
                var shard = args.self.GetShardGrain(args.key, await args.self.GetRoutingAsync());
                return await shard.DeleteAsync(args.key);
            },
            cancellationToken);
        if (existed) await PublishEventAsync(LatticeTreeEventKind.Delete, key);
        return existed;
    }

    public async Task<int> DeleteRangeAsync(string startInclusive, string endExclusive, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(startInclusive);
        ArgumentNullException.ThrowIfNull(endExclusive);
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceRangeDeleteAsync(startInclusive, endExclusive, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);

        // Behind the range-delete gate, and for the same reason as the single-key
        // delete: retracting a range from a tree that was never created is a no-op
        // that must not provision the tree. See IsTreeRegisteredAsync.
        if (!await IsTreeRegisteredAsync())
        {
            return 0;
        }

        LatticeTransactionContext.EnsureCurrent();
        StartCompactionReminderEnsure();
        cancellationToken.ThrowIfCancellationRequested();
        var deleted = LatticeIdempotencyContext.IsActive
            ? await RunMutationAsync(ct => DeleteRangeAsyncOuter(startInclusive, endExclusive, null, ct), cancellationToken)
            : await DeleteRangeAsyncOuter(startInclusive, endExclusive, null, cancellationToken);
        if (deleted > 0)
            await PublishEventAsync(LatticeTreeEventKind.DeleteRange, $"{startInclusive}..{endExclusive}");
        return deleted;
    }

    public async Task<int> DeleteRangeWherePredicateAsync(LatticePredicateNode predicate, string startInclusive, string endExclusive, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfUserOriginSystemDataTree();
        ThrowIfProtectedView();
        ThrowIfShuttingDown();
        ThrowIfLwwWriteToCrdtReplicatedTree();
        ArgumentNullException.ThrowIfNull(startInclusive);
        ArgumentNullException.ThrowIfNull(endExclusive);
        cancellationToken.ThrowIfCancellationRequested();
        await EnforceRangeDeleteAsync(startInclusive, endExclusive, cancellationToken);
        await ThrowIfWriteNotAdmittedAsync(cancellationToken);
        LatticeTransactionContext.EnsureCurrent();
        StartCompactionReminderEnsure();
        cancellationToken.ThrowIfCancellationRequested();
        var deleted = LatticeIdempotencyContext.IsActive
            ? await RunMutationAsync(ct => DeleteRangeAsyncOuter(startInclusive, endExclusive, predicate, ct), cancellationToken)
            : await DeleteRangeAsyncOuter(startInclusive, endExclusive, predicate, cancellationToken);
        if (deleted > 0)
            await PublishEventAsync(LatticeTreeEventKind.DeleteRange, $"{startInclusive}..{endExclusive}");
        return deleted;
    }

    private Task<int> DeleteRangeAsyncOuter(string startInclusive, string endExclusive, LatticePredicateNode? predicate, CancellationToken cancellationToken)
    {
        return RetryOnStaleRoutingAsync(
            (self: this, startInclusive, endExclusive, predicate, deadline: RangeDeleteDeadline(), cancellationToken),
            static args => args.self.DeleteRangeAsyncCore(args.startInclusive, args.endExclusive, args.predicate, args.deadline, args.cancellationToken),
            cancellationToken);
    }

    /// <summary>
    /// Deletes the range on every shard that owns part of it when the call returns. No shard
    /// refuses a range delete routed by an outdated map, so once its walks have returned the
    /// delete checks its routing against the registry and walks the owners of every slot that
    /// moved, under the same stamp, until nothing has (#6962).
    /// </summary>
    private async Task<int> DeleteRangeAsyncCore(string startInclusive, string endExclusive, LatticePredicateNode? predicate, long deadline, CancellationToken cancellationToken)
    {
        var routing = await GetRoutingAsync();
        cancellationToken.ThrowIfCancellationRequested();

        // Generate a single producer-side issue HLC for the entire range
        // delete and pin every per-leaf tombstone (across every shard in
        // the fan-out) to that HLC via LatticeHlcOverrideContext. This
        // preserves the cross-origin LWW invariant on the receiver side:
        // a DeleteRange authored at frontier T must not overwrite a
        // foreign-origin write whose HLC is strictly greater than T. The
        // single-HLC stamping also makes the producer-side and
        // receiver-side stamps bit-identical, so leaf-level LWW
        // resolution at the receiver agrees with the producer for every
        // key in the range.
        //
        // A locally authored delete's stamp is ticked past the highest clock
        // of every leaf it covers, not just this silo's wall time (issue
        // #4530): a leaf clock pushed ahead by a future-dated merged or
        // replicated row, or by clock skew between silos, would otherwise
        // out-rank it, and the acknowledged delete would sort below a row or a
        // decided saga's prepare already on the leaf - invisible at once and
        // lost to the saga's terminal. The same rule stamps a saga terminal
        // (ComputeTerminalHlcAsync).
        //
        // Nested DeleteRange (a user-level DeleteRange invoked from
        // inside a saga or split coordinator that already pinned an
        // override) keeps the outer override - the producer's authoring
        // frontier dominates and the inner walk inherits it. So does a
        // replicated or idempotency-keyed delete, whose stamp is the
        // source's or the caller's contract.
        var pinned = LatticeHlcOverrideContext.Current;
        HybridLogicalClock stamp;
        if (pinned is { } given)
        {
            stamp = given;
        }
        else
        {
            (routing, stamp) = await IssueRangeDeleteStampAsync(routing, startInclusive, endExclusive, cancellationToken);
        }

        // A stamp that comes from outside can belong to a delete that ended long ago, in another region or under the
        // same idempotency key, and what has been added to a counter since then must stay. A counter need not match
        // a predicate any more by the time it is deleted.
        var newerUntil = pinned is null && predicate is null ? deadline : (long?)null;
        var shards = routing.Map.GetPhysicalShardIndices();
        var total = 0;
        var reissues = 0;
        var carried = 0;
        long? firstWalksEnded = null;
        while (true)
        {
            var passDeleted = 0;
            var newerDeleted = 0;
            List<FrozenSlotReport>? frozen = null;

            // Epic #5605, member 2: fence each pass at the tree before any shard appends.
            // Every shard's walk is stamped with the tree's range-delete generation the
            // intent hands out; the close re-claims it once per WAL partition when every
            // walk has returned. The close only re-arms leaves, so the delete reports the end
            // of its walks and does not wait for it (#6940). A later pass opens an intent of
            // its own, because the first one's markers do not cover the shards it adds.
            // With the gate closed, or if the intent cannot be opened,
            // the walks go through the existing method and are appended unstamped, which
            // is always safe.
            var ticket = await OpenRangeDeleteIntentAsync(routing.PhysicalTreeId, shards, startInclusive, endExclusive);
            try
            {
                while (true)
                {
                    RangeDeleteWalks walks;
                    WalStampBelowFloorException? refusal;
                    using (LatticeHlcOverrideContext.With(stamp))
                    using (pinned is null ? LatticeFreshStampContext.Begin() : NoOpDisposable.Instance)
                    {
                        (walks, refusal) = await DeleteRangeFanOutAsync(
                            routing.PhysicalTreeId, shards, startInclusive, endExclusive, predicate, ticket, routing.Map, newerUntil, cancellationToken);
                    }

                    passDeleted += walks.Deleted;
                    newerDeleted += walks.NewerDeleted;
                    if (walks.Frozen is not null)
                    {
                        (frozen ??= []).AddRange(walks.Frozen);
                    }

                    if (refusal is null)
                    {
                        break;
                    }

                    // A replicated tree's WAL partition refuses a fresh stamp below its
                    // clock floor (issue #4586). A long fan-out can outlive the floor lag,
                    // so a refusal re-issues a fresh dominating stamp for the remainder: the
                    // keys already tombstoned keep theirs, and the walk re-runs under the new
                    // stamp, which skips them. The delete then lands as one stamp per
                    // uninterrupted run. A pinned stamp is its owner's contract, so a refusal
                    // propagates to that owner.
                    if (pinned is not null || reissues++ >= MaxRangeDeleteReissues)
                    {
                        System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(refusal);
                    }

                    var clock = await ProbeRangeClockAsync(routing.PhysicalTreeId, shards, startInclusive, endExclusive, cancellationToken);
                    stamp = HybridLogicalClock.Tick(clock > stamp ? clock : stamp);
                }
            }
            finally
            {
                if (ticket is { } opened)
                {
                    _ = ReportRangeDeleteWalksEndedAsync(routing.PhysicalTreeId, opened.IntentId);
                }
            }

            // A frozen slot's keys were reported apart by its old owner. Whichever of the two
            // shards still finds them live, they are the same keys: count them once (#6963).
            total += Math.Max(passDeleted, carried) + newerDeleted;
            carried = FrozenDeletes(routing, frozen);
            firstWalksEnded ??= System.Diagnostics.Stopwatch.GetTimestamp();
            var current = await ConfirmRoutingAsync(routing, cancellationToken);
            current = await AwaitFrozenSlotsMovedAsync(routing, current, frozen, firstWalksEnded.Value, cancellationToken);
            shards = ChangedSlotOwners(routing, current);
            if (shards.Count == 0)
            {
                return total;
            }

            ThrowIfRangeDeleteCannotSettle(firstWalksEnded.Value);
            routing = current;
        }
    }

    /// <summary>
    /// How long a range-delete intent may stay open when the silo has no finite
    /// response timeout to take its deadline from. Liveness only: a close before the
    /// walks finish sends their later pages unstamped.
    /// </summary>
    internal static readonly TimeSpan FallbackRangeDeleteIntentDeadline = TimeSpan.FromMinutes(5);

    /// <summary>The UTC ticks by which the caller of a range delete that arrives now is taken to have given up.</summary>
    private long RangeDeleteDeadline() =>
        SagaDecisionDeadline() is var deadline and not 0 ? deadline : DateTime.UtcNow.Add(FallbackRangeDeleteIntentDeadline).Ticks;

    /// <summary>
    /// Opens a range-delete intent at the tree's fence (epic #5605, member 2), or
    /// returns <see langword="null"/> when the append-fence gate is closed or the open
    /// fails. A failed open is reported ended, best effort: the open may still be queued
    /// or half done at the fence. An intent the report misses is closed by the fence's
    /// reminder at its deadline.
    /// </summary>
    private async Task<RangeDeleteFenceTicket?> OpenRangeDeleteIntentAsync(
        string physicalTreeId,
        IReadOnlyList<int> physicalShards,
        string startInclusive,
        string endExclusive)
    {
        if (services.GetService<IWalAppendFenceGate>() is not { IsOpen: true })
        {
            return null;
        }

        var intentId = Guid.NewGuid();
        var deadline = RangeDeleteDeadline();

        try
        {
            var generation = await grainFactory
                .GetGrain<ITreeRangeDeleteFenceGrain>(physicalTreeId)
                .OpenIntentAsync(intentId, startInclusive, endExclusive, deadline, physicalShards.ToArray());
            return new RangeDeleteFenceTicket(intentId, generation);
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "Tree {TreeId}: could not open a range-delete intent; the delete runs unfenced and its records are appended unstamped (epic #5605).",
                physicalTreeId);
            _ = ReportRangeDeleteWalksEndedAsync(physicalTreeId, intentId);
            return null;
        }
    }

    /// <summary>
    /// Reports that every walk of range-delete intent <paramref name="intentId"/> has ended,
    /// so the fence may close it (#6940). Run in the background, never awaited by the delete.
    /// A fence on an older build does not know the report, and only on that definite failure
    /// is it asked to close the intent at once, as that build's own callers do. Any other
    /// failure is logged and left to the fence's reminder, which closes the intent at its
    /// deadline. Never throws.
    /// </summary>
    private async Task ReportRangeDeleteWalksEndedAsync(string physicalTreeId, Guid intentId)
    {
        try
        {
            var fence = grainFactory.GetGrain<ITreeRangeDeleteFenceGrain>(physicalTreeId);
            try
            {
                await fence.EndWalksAsync(intentId);
            }
            catch (Exception methodUnknown) when (WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(methodUnknown))
            {
                await fence.CloseIntentAsync(intentId);
            }
        }
        catch (Exception ex)
        {
            logger.LogDebug(
                ex,
                "Tree {TreeId}: could not report the end of range-delete intent {IntentId}; the fence's reminder closes it at its deadline (epic #5605).",
                physicalTreeId,
                intentId);
        }
    }

    /// <summary>
    /// How many times a range delete re-issues its stamp after a WAL partition
    /// refuses it below the clock floor before reporting the refusal (issue
    /// #4586). Each re-issue mints a stamp past every covered leaf's clock, so a
    /// second refusal needs the fan-out to outlive another whole floor lag.
    /// </summary>
    private const int MaxRangeDeleteReissues = 3;

    /// <summary>
    /// A clock-floor refusal of one shard's range-delete walk, carrying how many
    /// keys the walk had already deleted (issue #4586). Raised and caught inside
    /// this grain only, so it never crosses a grain boundary.
    /// </summary>
    private sealed class RangeDeleteRefusedException(int deleted, WalStampBelowFloorException refusal)
        : Exception(refusal.Message, refusal)
    {
        /// <summary>Keys the shard's walk deleted before the refusal.</summary>
        public int Deleted { get; } = deleted;

        /// <summary>The partition's refusal.</summary>
        public WalStampBelowFloorException Refusal { get; } = refusal;
    }

    /// <summary>
    /// Fans one range delete out to every physical shard under the HLC override
    /// in scope and returns the total deleted. A clock-floor refusal from any
    /// shard is returned, not thrown, once every shard has finished, with the
    /// count of what the other shards and the refused shard's earlier batches
    /// deleted, so the caller can re-issue for the remainder. Any other failure
    /// is thrown.
    /// </summary>
    private async Task<(RangeDeleteWalks Walks, WalStampBelowFloorException? Refusal)> DeleteRangeFanOutAsync(
        string physicalTreeId,
        IReadOnlyList<int> physicalShards,
        string startInclusive,
        string endExclusive,
        LatticePredicateNode? predicate,
        RangeDeleteFenceTicket? ticket,
        ShardMap map,
        long? newerUntil,
        CancellationToken cancellationToken)
    {

        // Fan out to all physical shards in parallel - any may contain keys in the range.
        // Per-shard ShardActivationRetry wrap: a single shard's cold-start
        // seed-timeout retries only that shard, not the whole fan-out.
        //
        // Each shard's walk is work-bounded (issue 1956), so it tombstones a
        // bounded number of leaves and returns a resume key rather than holding
        // its non-reentrant shard for the whole range. This loop drives each
        // shard to completion, preserving the end-state guarantee that every
        // key in the range is tombstoned. The enclosing hlcScope stays in force
        // across every batch, so all tombstones keep the single issue HLC.
        var tasks = new Task<ShardRangeDeleteWalk>[physicalShards.Count];
        for (int i = 0; i < physicalShards.Count; i++)
        {
            var shard = GetShardGrainByIndex(physicalTreeId, physicalShards[i]);
            tasks[i] = DrainShardRangeDeleteAsync(shard, startInclusive, endExclusive, predicate, ticket, newerUntil is null ? null : new(map, physicalShards[i], newerUntil.Value), cancellationToken);
        }

        try
        {
            await Task.WhenAll(tasks);
        }
        catch
        {
            // Inspected per task below.
        }

        cancellationToken.ThrowIfCancellationRequested();

        var total = 0;
        var newerDeleted = 0;
        List<FrozenSlotReport>? frozen = null;
        WalStampBelowFloorException? refusal = null;
        for (int i = 0; i < tasks.Length; i++)
        {
            var task = tasks[i];
            if (task.IsCompletedSuccessfully)
            {
                total += task.Result.Deleted;
                newerDeleted += task.Result.NewerDeleted;
                AddFrozen(physicalShards[i], task.Result.Frozen, ref frozen);
                continue;
            }

            var fault = task.Exception?.InnerException;
            if (fault is RangeDeleteRefusedException refused)
            {
                total += refused.Deleted;
                refusal ??= refused.Refusal;
                continue;
            }

            await task;
        }

        return (new RangeDeleteWalks(total, frozen, newerDeleted), refusal);
    }

    /// <summary>
    /// Drives one shard's work-bounded range delete to completion, resuming
    /// from the key each batch reports until the shard reports it has no more
    /// of the range left. Resumption is by key rather than leaf grain id, so a
    /// leaf reclaimed between two batches cannot silently truncate the walk.
    /// </summary>
    private static async Task<ShardRangeDeleteWalk> DrainShardRangeDeleteAsync(
        IShardRootGrain shard,
        string startInclusive,
        string endExclusive,
        LatticePredicateNode? predicate,
        RangeDeleteFenceTicket? ticket,
        NewerCrdtKeyDeletes? newerKeys,
        CancellationToken cancellationToken)
    {
        var total = 0;
        var newerDeleted = 0;
        List<SealedSlotDeletes>? frozen = null;
        var from = startInclusive;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var cursor = from;
            ShardRangeDeletePage page;
            try
            {
                var fenced = ticket;
                page = await ShardActivationRetry.RunAsync(
                    () => fenced is { } t
                        ? shard.DeleteRangeBoundedStampedAsync(cursor, endExclusive, predicate, t)
                        : shard.DeleteRangeBoundedAsync(cursor, endExclusive, predicate));
            }
            catch (Exception methodUnknown) when (ticket is not null && WalAppendFenceMethodProbe.IsDefiniteMethodUnknown(methodUnknown))
            {
                // Epic #5605, member 2: the shard root is hosted by an older build that
                // joined before this silo's gate observed it. Only on that definite
                // failure does the walk go on unfenced, through the existing method.
                ticket = null;
                continue;
            }
            catch (WalStampBelowFloorException refusal)
            {
                // Issue #4586: carry what this shard already deleted, so the
                // re-issued walk's count adds only the remainder.
                throw new RangeDeleteRefusedException(total + newerDeleted, refusal);
            }

            total += page.Deleted;
            if (page.FrozenSlots is { } met)
            {
                (frozen ??= []).Add(met);
            }

            if (newerKeys is { } allowed && page.NewerCrdtKeys is { Count: > 0 } newer)
            {
                var (deleted, moved) = await DeleteNewerCrdtKeysAsync(shard, newer, allowed);
                newerDeleted += deleted;
                if (moved is not null)
                {
                    (frozen ??= []).Add(moved);
                }
            }

            if (page.ResumeFromInclusive is not { } next)
                return new ShardRangeDeleteWalk(total, frozen, newerDeleted);

            // The shard guarantees a strictly advancing resume key, but assert
            // it here too: a non-advancing cursor would spin this loop forever
            // against a shard from a build with a different notion of progress.
            if (string.CompareOrdinal(next, from) <= 0)
                return new ShardRangeDeleteWalk(total, frozen, newerDeleted);

            from = next;
        }
    }

    /// <summary>How many counters of one shard a range delete removes at a time.</summary>
    private const int NewerCrdtKeyDeletesInFlight = 8;

    /// <summary>
    /// What a range delete needs to delete the counters that <paramref name="Shard"/> reports: the map it was routed
    /// by, and the UTC ticks after which it may delete no more of them.
    /// </summary>
    private readonly record struct NewerCrdtKeyDeletes(ShardMap Map, int Shard, long Deadline);

    /// <summary>
    /// Deletes the CRDT rows that a range delete has met on <paramref name="shard"/> and left alone, because they were
    /// changed after it had got its stamp, and hold what was in them before as well (issue #7033). Each delete is an
    /// ordinary one with a stamp of its own, so every copy of the key gets it as it gets any other. The changes that it
    /// removes were made while the range delete was running, so they count as before it.
    /// <para>
    /// A row in a slot that the map gives to another shard is a copy, as the surviving shard of a merge has them. It
    /// is left to its owner: this shard would accept the delete, and stamp it by its own clock.
    /// </para>
    /// </summary>
    /// <returns>
    /// How many were deleted, and the slots of those that have moved. Such a key is not followed to its new shard: the
    /// range delete visits that one, and it can tell what in its row came before the delete.
    /// </returns>
    /// <exception cref="TimeoutException">
    /// The caller has given up by now, and what is added to a counter from then on has to stay.
    /// </exception>
    private static async Task<(int Deleted, SealedSlotDeletes? Moved)> DeleteNewerCrdtKeysAsync(
        IShardRootGrain shard, IReadOnlyList<string> reported, NewerCrdtKeyDeletes allowed)
    {
        var slots = allowed.Map.VirtualShardCount;
        List<string> keys = [.. reported.Where(key => allowed.Map.Slots[ShardMap.GetVirtualSlot(key, slots)] == allowed.Shard)];
        var deleted = 0;
        SortedDictionary<int, int>? moved = null;
        using var ownStamps = LatticeHlcOverrideContext.With(null);
        for (var i = 0; i < keys.Count; i += NewerCrdtKeyDeletesInFlight)
        {
            if (DateTime.UtcNow.Ticks >= allowed.Deadline)
            {
                throw new TimeoutException(
                    "The range delete ran out of time. Some counters that were increased while it was running still hold what was in them before. Repeat it.");
            }

            var deletes = new Task<bool?>[Math.Min(NewerCrdtKeyDeletesInFlight, keys.Count - i)];
            for (var j = 0; j < deletes.Length; j++)
            {
                deletes[j] = DeleteUnlessMovedAsync(keys[i + j]);
            }

            var existed = await Task.WhenAll(deletes);
            for (var j = 0; j < existed.Length; j++)
            {
                if (existed[j] is null)
                    (moved ??= []).TryAdd(ShardMap.GetVirtualSlot(keys[i + j], slots), 0);
                else if (existed[j] == true)
                    deleted++;
            }
        }

        return (deleted, SealedSlotDeletes.From(slots, moved));

        async Task<bool?> DeleteUnlessMovedAsync(string key)
        {
            try
            {
                return await shard.DeleteAsync(key);
            }
            catch (StaleShardRoutingException)
            {
                return null;
            }
        }
    }

    /// <summary>
    /// The highest clock of every leaf a range delete covers on
    /// <paramref name="physicalShards"/>, probed in parallel; the delete's stamp is a tick
    /// past it (issue #4530). A leaf's clock has merged the stamp of
    /// every row and prepared bucket it holds, so the delete sorts above
    /// everything already written in its range - including a decided saga's
    /// prepares - wherever the leaf's clock stands against this silo's wall time.
    /// A write that lands on a covered leaf after its probe is concurrent with
    /// the delete, so either order is a valid linearisation.
    /// </summary>
    private async Task<HybridLogicalClock> ProbeRangeClockAsync(
        string physicalTreeId,
        IReadOnlyList<int> physicalShards,
        string startInclusive,
        string endExclusive,
        CancellationToken cancellationToken)
    {
        var probes = new Task<HybridLogicalClock>[physicalShards.Count];
        for (var i = 0; i < physicalShards.Count; i++)
        {
            var shard = GetShardGrainByIndex(physicalTreeId, physicalShards[i]);
            probes[i] = DrainShardRangeClockAsync(shard, startInclusive, endExclusive, cancellationToken);
        }

        await Task.WhenAll(probes);
        cancellationToken.ThrowIfCancellationRequested();

        var max = HybridLogicalClock.Zero;
        for (var i = 0; i < probes.Length; i++)
        {
            if (probes[i].Result > max) max = probes[i].Result;
        }

        return max;
    }

    private static async Task<HybridLogicalClock> DrainShardRangeClockAsync(
        IShardRootGrain shard,
        string startInclusive,
        string endExclusive,
        CancellationToken cancellationToken)
    {
        var max = HybridLogicalClock.Zero;
        var from = startInclusive;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var cursor = from;
            var page = await ShardActivationRetry.RunAsync(
                () => shard.GetRangeClockBoundedAsync(cursor, endExclusive));
            if (page.MaxClock > max) max = page.MaxClock;

            // As for the delete: stop on completion, or on a resume key that does
            // not advance.
            if (page.ResumeFromInclusive is not { } next || string.CompareOrdinal(next, from) <= 0)
                return max;

            from = next;
        }
    }

    public async Task<int> CountAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedViewRead();
        cancellationToken.ThrowIfCancellationRequested();

        // Read-path access-gate key-filter. When a filter is present the count
        // must reflect only authorized keys, so it is computed by enumerating
        // the (server-side) key stream and counting keys the filter admits -
        // consistent by construction with the filtered KeysAsync enumeration.
        // On the default (null gate / system-origin) path the filter is null and
        // the cheap fan-out count path below is used unchanged.
        var keyFilter = await ResolveRangeReadKeyFilterAsync(null, null, cancellationToken);
        if (keyFilter is not null)
            return await CountUnderFilterAsync(null, null, keyFilter, cancellationToken);

        return await CountAcrossSwitchAsync(() => CountAsyncCore(cancellationToken), cancellationToken);
    }

    public async Task<int> CountAsync(string? startInclusive, string? endExclusive, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedViewRead();
        cancellationToken.ThrowIfCancellationRequested();

        // Read-path access-gate key-filter over the requested range: see the
        // whole-tree CountAsync overload for the rationale. Null on the default
        // path (cheap fan-out count is used unchanged).
        var keyFilter = await ResolveRangeReadKeyFilterAsync(startInclusive, endExclusive, cancellationToken);
        if (keyFilter is not null)
            return await CountUnderFilterAsync(startInclusive, endExclusive, keyFilter, cancellationToken);

        return await CountAcrossSwitchAsync(() => RangedCountAsyncCore(startInclusive, endExclusive, cancellationToken), cancellationToken);
    }

    /// <summary>
    /// Whole-tree strongly-consistent count. Delegates to
    /// <see cref="RangedCountAsyncCore"/> with unbounded range
    /// <c>(null, null)</c> so the intricate split-reconciliation machinery
    /// lives in exactly one place.
    /// </summary>
    private Task<int> CountAsyncCore(CancellationToken cancellationToken) =>
        RangedCountAsyncCore(null, null, cancellationToken);

    /// <summary>
    /// Counts only the keys an access-gate <see cref="LatticeAccessDecision.KeyFilter"/>
    /// admits over the half-open range
    /// [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>).
    /// Used only when a read-path filter is present (the auth-enabled path); it
    /// enumerates the server-side key stream (via <see cref="KeysAsyncCore"/>
    /// with the gate already resolved, so the gate is not consulted a second
    /// time) and counts keys the supplied <paramref name="keyFilter"/> keeps, so
    /// the result is consistent by construction with the filtered
    /// <c>KeysAsync</c> enumeration. Keys are streamed, never their values, so no
    /// value crosses the wire.
    /// </summary>
    private async Task<int> CountUnderFilterAsync(
        string? startInclusive,
        string? endExclusive,
        Func<string, bool> keyFilter,
        CancellationToken cancellationToken)
    {
        var count = 0;
        await foreach (var key in KeysAsyncCore(
            startInclusive, endExclusive, reverse: false, prefetch: null,
            predicate: null, enforceAccessGate: false, cancellationToken))
        {
            if (keyFilter(key))
                count++;
        }
        return count;
    }

    /// <summary>
    /// Strongly-consistent live key count over the half-open key range
    /// [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>)
    /// across all physical shards of this tree (a <see langword="null"/>
    /// bound is unbounded on that side). Tolerates concurrent adaptive shard
    /// splits by asking every physical shard to count only the virtual slots
    /// it currently owns per the authoritative <see cref="ShardMap"/>, then
    /// re-reading the map after the fan-out and retrying on any version
    /// change. Fully-covered leaves contribute their full count; only
    /// boundary leaf(s) are partial-counted, and no keys are materialised
    /// across the wire on either path.
    /// <para>
    /// This supersedes an earlier design that fanned out via
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.CountWithMovedAwayAsync"/> and relied on
    /// each source shard filtering its moved-slot keys via
    /// <c>SplitInProgress.Phase</c>. That protocol had a gap: the split
    /// coordinator publishes the new <see cref="ShardMap"/> (including the
    /// target shard) before advancing the source shard's persisted phase to
    /// <c>Reject</c>. During that window the source did not filter
    /// moved-slot keys while the target already held them, and a count
    /// arriving in the window double-counted each migrating-slot key.
    /// Routing per-slot through the current map closes that window by
    /// construction: each virtual slot is counted exactly once, against the
    /// shard the map identifies as its current owner.
    /// </para>
    /// <para>
    /// Bounded by <see cref="LatticeOptions.MaxScanRetries"/>; throws
    /// <see cref="InvalidOperationException"/> when topology changes faster
    /// than the orchestrator can converge. System trees skip reconciliation
    /// (they never participate in adaptive splits and the registry would
    /// deadlock on itself).
    /// </para>
    /// </summary>
    private async Task<int> RangedCountAsyncCore(string? startInclusive, string? endExclusive, CancellationToken cancellationToken)
    {
        var (physicalTreeId, shardMap0) = await GetRoutingAsync();
        cancellationToken.ThrowIfCancellationRequested();
        var physicalShards = shardMap0.GetPhysicalShardIndices();

        var registry = grainFactory.GetLatticeRegistry();
        var maxRetries = Math.Max(1, Options.MaxScanRetries);
        LatticeTransactionOutcomeUnavailableException? unavailableCause = null;
        var missingValues = NewMissingValueWait();

        for (int attempt = 0; attempt < maxRetries; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            unavailableCause = null;
            if (attempt > 0)
            {
                InvalidateShardMap();
                (physicalTreeId, shardMap0) = await GetRoutingAsync();
                physicalShards = shardMap0.GetPhysicalShardIndices();
            }

            var versionAtStart = shardMap0.Version;
            var virtualShardCount = shardMap0.Slots.Length;

            // Per-attempt double-checked TxRegistry snapshot. snap1 is
            // stamped onto the ambient for the lifetime of the fan-out
            // so every leaf applies the same registry decision view (a
            // linearizable scan over the InFlight->Committed
            // transition). snap2, taken after the fan-out, is checked
            // against snap1 alongside the shard-map version stability
            // check below - either an InFlight->Committed transition or
            // a topology change forces a retry. The single-shot
            // snapshot pattern (snap1 only, fixed for the lifetime of
            // the call) is insufficient because per-leaf drain into
            // Entries on TxCommit is irreversible: a reader whose snap1
            // was taken before MarkCommittedAsync but whose fan-out
            // reaches some leaves after their drain observes drained
            // leaves returning post-saga Entries while sibling
            // undrained leaves consult snap1.InFlight and fall through
            // to pre-saga Entries - split observation that defeats
            // strict per-tree atomic visibility. When the registry cannot
            // vouch for the read, RunRegistryVerifiedPassAsync fails the
            // attempt closed if any leaf needed a saga decision (#3641).

            // Fast path: Version == 0 means the default identity map is in
            // effect - no split has ever been persisted for this tree.
            // ShardMap.Version is monotonically incremented on every persist,
            // so if it is still 0 at the end of the call, no split can have
            // started during our fan-out. Use the cheap leaf.CountAsync()
            // path (full leaf count, in-range bound applied at the leaf) and
            // avoid BuildOwnedSlotMap / per-key slot hashing / binary-search
            // entirely.
            if (versionAtStart == 0L)
            {
                var simplePass = await RunRegistryVerifiedPassAsync(
                    () => SimpleSumCountAsync(physicalTreeId, physicalShards, startInclusive, endExclusive, missingValues));
                var mapAfter = await registry.GetShardMapAsync(TreeId) ?? shardMap0;
                if (mapAfter.Version != 0L) { shardMap0 = mapAfter; continue; }
                if (!simplePass.Accepted) { unavailableCause = simplePass.UnavailableCause; continue; }
                return simplePass.Value;
            }

            // Partition virtual slots by current owner per the
            // authoritative map and ask each physical shard to count only
            // its owned slots (additionally bounded to the range). This
            // makes the result topology-consistent with the observed map
            // snapshot regardless of where each shard is in its per-split
            // phase machine.
            var ownedByShard = BuildOwnedSlotMap(shardMap0);
            var slotPass = await RunRegistryVerifiedPassAsync(async () =>
            {
                var pass1Tasks = new Task<int>[physicalShards.Count];
                for (int i = 0; i < physicalShards.Count; i++)
                {
                    var physicalIdx = physicalShards[i];
                    var shard = GetShardGrainByIndex(physicalTreeId, physicalIdx);
                    if (!ownedByShard.TryGetValue(physicalIdx, out var owned) || owned.Length == 0)
                    {
                        // Shard referenced by the map but owning no slots (pathological).
                        pass1Tasks[i] = Task.FromResult(0);
                        continue;
                    }
                    // Per-shard ShardActivationRetry wrap: a single shard's
                    // cold-start seed-timeout retries only that shard, not
                    // the whole fan-out. Each shard's walk is work-bounded
                    // (issue 1971) and driven to completion here, so the shard
                    // is released between batches instead of being held for its
                    // whole leaf chain.
                    pass1Tasks[i] = DriveShardCountForSlotsAsync(
                        shard, owned, virtualShardCount, startInclusive, endExclusive, missingValues);
                }
                await Task.WhenAll(pass1Tasks);

                var total = 0;
                for (int i = 0; i < pass1Tasks.Length; i++)
                    total += pass1Tasks[i].Result;
                return total;
            });

            // Unconditional stability check: if the shard-map version moved
            // while pass1 was in flight, the per-shard counts may have
            // spanned an inconsistent snapshot. Discard and retry against
            // the fresh map.
            var shardMapNow = await registry.GetShardMapAsync(TreeId) ?? shardMap0;
            if (shardMapNow.Version != versionAtStart) continue;

            // TxRegistry stability check: an InFlight->Committed
            // transition during the fan-out forces a retry under a
            // fresh snapshot.
            if (!slotPass.Accepted) { unavailableCause = slotPass.UnavailableCause; continue; }

            return slotPass.Value;
        }

        if (unavailableCause is not null) throw OutcomeUnavailableAfterRetries(unavailableCause);
        throw new InvalidOperationException(
            $"CountAsync exceeded {Options.MaxScanRetries} retries while topology kept changing. " +
            "Increase LatticeOptions.MaxScanRetries or reduce concurrent split activity.");
    }

    private async Task<int> SimpleSumCountAsync(
        string physicalTreeId, IReadOnlyList<int> physicalShards, string? startInclusive, string? endExclusive, MissingValueWait missingValues)
    {
        // Per-shard ShardActivationRetry wrap: a single shard's cold-start
        // seed-timeout retries only that shard, not the whole fan-out.
        //
        // Each shard's walk is work-bounded (issue 1971), so it counts a
        // bounded number of leaves and returns a resume key rather than holding
        // its non-reentrant shard for the whole chain. This loop drives each
        // shard's batches to completion and sums them, so ILattice.CountAsync
        // remains one logical call. Resumption is by key rather than leaf grain
        // id, so a leaf reclaimed between batches cannot silently end a walk.
        //
        // The loop stays inside this single LatticeGrain invocation on purpose:
        // LatticeGrain is [StatelessWorker] with no persistent state, and the
        // ambient LatticeRegistrySnapshotContext pin that gives the count its
        // atomic visibility flows through this one call chain. Pushing the loop
        // out to the caller would lose the pin and with it the guarantee.
        var tasks = new Task<int>[physicalShards.Count];
        for (int i = 0; i < physicalShards.Count; i++)
        {
            var shard = GetShardGrainByIndex(physicalTreeId, physicalShards[i]);
            tasks[i] = DriveShardCountAsync(shard, startInclusive, endExclusive, missingValues);
        }
        await Task.WhenAll(tasks);
        var total = 0;
        for (int i = 0; i < tasks.Length; i++) total += tasks[i].Result;
        return total;
    }

    /// <summary>
    /// Drives one shard's work-bounded count to completion, resuming from the
    /// key each batch reports until the shard reports it has no more of the
    /// range left, and summing the batches into the shard's total.
    /// <para>
    /// Resumption is by key rather than leaf grain id, so a leaf split,
    /// consolidated, or reclaimed between two batches is re-descended to
    /// whichever leaf now owns the key instead of silently ending the walk on a
    /// virtual-activated empty grain.
    /// </para>
    /// </summary>
    private static async Task<int> DriveShardCountAsync(
        IShardRootGrain shard, string? startInclusive, string? endExclusive, MissingValueWait missingValues)
    {
        var total = 0;
        var cursor = startInclusive;
        while (true)
        {
            var page = await missingValues.RunAsync(
                () => ShardActivationRetry.RunAsync(() => shard.CountBoundedAsync(cursor, endExclusive)));
            total += page.Count;
            if (page.ResumeFromInclusive is not { } next)
                return total;
            cursor = next;
        }
    }

    /// <summary>
    /// Drives one shard's work-bounded per-slot count to completion, resuming
    /// by key as <see cref="DriveShardCountAsync"/> does.
    /// </summary>
    private static async Task<int> DriveShardCountForSlotsAsync(
        IShardRootGrain shard, int[] owned, int virtualShardCount,
        string? startInclusive, string? endExclusive, MissingValueWait missingValues)
    {
        var total = 0;
        var cursor = startInclusive;
        while (true)
        {
            var page = await missingValues.RunAsync(
                () => ShardActivationRetry.RunAsync(
                    () => shard.CountForSlotsBoundedAsync(owned, virtualShardCount, cursor, endExclusive)));
            total += page.Count;
            if (page.ResumeFromInclusive is not { } next)
                return total;
            cursor = next;
        }
    }

    /// <summary>
    /// Partitions the virtual slots of <paramref name="map"/> by their
    /// currently-owning physical shard, returning a dictionary mapping
    /// physical shard index to its sorted owned-slot array. Used by
    /// <see cref="CountAsyncCore"/> and <see cref="CountPerShardAsyncCore"/>
    /// to route per-slot count requests through the authoritative map.
    /// </summary>
    internal static Dictionary<int, int[]> BuildOwnedSlotMap(ShardMap map)
        => BuildOwnedSlotMap(map.Slots);

    /// <summary>
    /// Partitions <paramref name="slots"/> - a shard map's raw virtual-slot
    /// array - by owning physical shard, returning a dictionary mapping
    /// physical shard index to its ascending owned-slot array. Shared by the
    /// count-routing paths and by the snapshot cursor's per-shard ownership
    /// filter, which need the identical partition of the identical input.
    /// </summary>
    internal static Dictionary<int, int[]> BuildOwnedSlotMap(int[] slots)
    {
        // Each per-owner array is emitted in ascending slot order, so no
        // secondary Array.Sort is needed.
        //
        // The values in Slots are *physical* shard indices - small, dense and
        // non-negative, bounded by the tree's pinned physical shard count (64
        // by default, and at most MaxPhysicalShardsPerTree - 256 by default -
        // under autonomic splitting) - while the slot array itself is
        // sized to the *virtual* shard count (default 4096). Bucketing by
        // owner into owner-indexed arrays therefore replaces five dictionary
        // hash probes per virtual slot (the count read and write of the
        // counting pass, then the cursor read, bucket read and cursor write
        // of the fill pass) with plain array indexing, and drops both
        // intermediate Dictionary<int, int> instances. This mirrors the
        // bool-bitmap dedup ShardMap.GetPhysicalShardIndices already applies
        // over the very same value domain.
        if (slots.Length == 0) return new Dictionary<int, int[]>();

        var maxOwner = -1;
        var dense = true;
        for (int s = 0; s < slots.Length; s++)
        {
            var owner = slots[s];
            if (owner < 0) { dense = false; break; }
            if (owner > maxOwner) maxOwner = owner;
        }

        // A negative owner cannot index a bucket array, and a pathologically
        // sparse one would make the dense buckets larger than the slot array
        // itself. Neither is emitted by any production path (CreateDefault
        // and the split logic both produce small non-negative indices), so
        // this only guards a hand-seeded map; it falls back to the
        // hash-probing form, which handles any int owner.
        if (!dense || maxOwner >= slots.Length)
            return BuildOwnedSlotMapSparse(slots);

        var width = maxOwner + 1;
        var counts = new int[width];
        for (int s = 0; s < slots.Length; s++)
            counts[slots[s]]++;

        var distinct = 0;
        for (int o = 0; o < width; o++)
        {
            if (counts[o] != 0) distinct++;
        }

        var result = new Dictionary<int, int[]>(distinct);
        var buckets = new int[width][];
        for (int o = 0; o < width; o++)
        {
            var n = counts[o];
            if (n == 0) continue;
            var bucket = new int[n];
            buckets[o] = bucket;
            result[o] = bucket;
        }

        // `counts` doubles as the per-owner write cursor: each entry is
        // decremented from its total down to zero, so walking the slots from
        // the top down lands the lowest slot at index 0 and leaves every
        // bucket in ascending order - no second cursor array, no sort.
        for (int s = slots.Length - 1; s >= 0; s--)
        {
            var owner = slots[s];
            buckets[owner]![--counts[owner]] = s;
        }

        return result;
    }

    /// <summary>
    /// Owner-partitions <paramref name="slots"/> through hashed dictionaries.
    /// Fallback for the (non-production) maps whose physical indices are
    /// negative or too sparse for <see cref="Orleans.Lattice.BPlusTree.Grains.LatticeGrain.BuildOwnedSlotMap(Orleans.Lattice.ShardMap)"/>'s dense
    /// buckets; produces an identical result for any input.
    /// </summary>
    private static Dictionary<int, int[]> BuildOwnedSlotMapSparse(int[] slots)
    {
        var counts = new Dictionary<int, int>();
        for (int s = 0; s < slots.Length; s++)
        {
            ref var c = ref CollectionsMarshal.GetValueRefOrAddDefault(counts, slots[s], out _);
            c++;
        }

        var result = new Dictionary<int, int[]>(counts.Count);
        var cursors = new Dictionary<int, int>(counts.Count);
        foreach (var kv in counts)
        {
            result[kv.Key] = new int[kv.Value];
            cursors[kv.Key] = 0;
        }

        for (int s = 0; s < slots.Length; s++)
        {
            var owner = slots[s];
            var pos = cursors[owner];
            result[owner][pos] = s;
            cursors[owner] = pos + 1;
        }
        return result;
    }

    /// <summary>
    /// Groups <paramref name="slots"/> by their owning physical shard per
    /// <paramref name="map"/>, emitting each owner's slots as an ascending
    /// array ready for the per-slot shard RPC. Out-of-range slots are
    /// silently dropped.
    /// </summary>
    /// <remarks>
    /// Owners are <em>physical</em> shard indices - small, dense and
    /// non-negative, bounded by the tree's pinned physical shard count (64 by
    /// default, and at most <see cref="LatticeOptions.MaxPhysicalShardsPerTree"/>
    /// - 256 by default - under autonomic splitting) - so a counting pass into an
    /// owner-indexed <c>int[]</c> replaces two dictionary hash probes per
    /// requested slot. Counting first also sizes every bucket exactly, which
    /// drops the <c>List&lt;int&gt;</c> growth chain and the separate
    /// copy-then-sort step the callers previously performed on each bucket.
    /// The same dense-versus-sparse guard as
    /// <see cref="BuildOwnedSlotMap(int[])"/> keeps hand-seeded maps with
    /// negative or pathologically sparse owners on the hashing fallback.
    /// </remarks>
    internal static Dictionary<int, int[]> GroupSlotsByOwner(HashSet<int> slots, ShardMap map)
    {
        var mapSlots = map.Slots;
        if (slots.Count == 0 || mapSlots.Length == 0)
            return [];

        var maxOwner = -1;
        var dense = true;
        foreach (var s in slots)
        {
            if ((uint)s >= (uint)mapSlots.Length) continue;
            var owner = mapSlots[s];
            if (owner < 0) { dense = false; break; }
            if (owner > maxOwner) maxOwner = owner;
        }

        // Every requested slot fell outside the map's slot array.
        if (dense && maxOwner < 0)
            return [];

        if (!dense || maxOwner >= mapSlots.Length)
            return GroupSlotsByOwnerSparse(slots, mapSlots);

        var width = maxOwner + 1;
        var counts = new int[width];
        foreach (var s in slots)
        {
            if ((uint)s >= (uint)mapSlots.Length) continue;
            counts[mapSlots[s]]++;
        }

        var distinct = 0;
        for (int o = 0; o < width; o++)
        {
            if (counts[o] != 0) distinct++;
        }

        var result = new Dictionary<int, int[]>(distinct);
        var buckets = new int[width][];
        for (int o = 0; o < width; o++)
        {
            var n = counts[o];
            if (n == 0) continue;
            var bucket = new int[n];
            buckets[o] = bucket;
            result[o] = bucket;
            // `counts` is reused below as the per-owner write cursor.
            counts[o] = 0;
        }

        foreach (var s in slots)
        {
            if ((uint)s >= (uint)mapSlots.Length) continue;
            var owner = mapSlots[s];
            buckets[owner]![counts[owner]++] = s;
        }

        // HashSet<int> enumeration order is unspecified, so each bucket is
        // sorted in place. Sorting the exact-size buckets costs at most as
        // much as one sort of the whole set and needs no intermediate copy.
        for (int o = 0; o < width; o++)
        {
            var bucket = buckets[o];
            if (bucket is not null && bucket.Length > 1)
                Array.Sort(bucket);
        }

        return result;
    }

    /// <summary>
    /// Owner-groups <paramref name="slots"/> through hashed dictionaries.
    /// Fallback for the (non-production) maps whose physical indices are
    /// negative or too sparse for <see cref="GroupSlotsByOwner"/>'s dense
    /// buckets; produces an identical result for any input.
    /// </summary>
    private static Dictionary<int, int[]> GroupSlotsByOwnerSparse(HashSet<int> slots, int[] mapSlots)
    {
        var lists = new Dictionary<int, List<int>>();
        foreach (var s in slots)
        {
            if ((uint)s >= (uint)mapSlots.Length) continue;
            ref var list = ref CollectionsMarshal.GetValueRefOrAddDefault(lists, mapSlots[s], out _);
            (list ??= []).Add(s);
        }

        var result = new Dictionary<int, int[]>(lists.Count);
        foreach (var (owner, list) in lists)
        {
            var arr = list.ToArray();
            Array.Sort(arr);
            result[owner] = arr;
        }
        return result;
    }

    /// <summary>
    /// Computes the set of virtual slots whose owning physical shard differs
    /// between <paramref name="oldMap"/> and <paramref name="newMap"/>.
    /// Used by strongly-consistent scans to detect topology changes that
    /// happened between the start and end of a scan pass.
    /// </summary>
    internal static HashSet<int>? ComputeOwnerDiff(ShardMap oldMap, ShardMap newMap)
    {
        if (newMap.Version == oldMap.Version) return null;
        HashSet<int>? diff = null;
        var n = Math.Min(oldMap.Slots.Length, newMap.Slots.Length);
        for (int s = 0; s < n; s++)
        {
            if (oldMap.Slots[s] != newMap.Slots[s])
                (diff ??= []).Add(s);
        }
        return diff;
    }

    public async Task<IReadOnlyList<int>> CountPerShardAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        ThrowIfProtectedViewRead();
        cancellationToken.ThrowIfCancellationRequested();

        // Hard-deny fail-closed: a per-shard count exposes the physical shard
        // count and per-shard key distribution, which cannot be narrowed by a
        // per-key filter without full enumeration. A denied or partially-
        // authorized caller is refused rather than shown real (or zero-padded)
        // counts, so no structural information leaks across the authz boundary.
        await EnforceUniformRangeReadAsync(null, null, cancellationToken);
        return await CountAcrossSwitchAsync(() => CountPerShardAsyncCore(cancellationToken), cancellationToken);
    }

    private async Task<IReadOnlyList<int>> CountPerShardAsyncCore(CancellationToken cancellationToken)
    {
        var (physicalTreeId, shardMap) = await GetRoutingAsync();
        var physicalShards = shardMap.GetPhysicalShardIndices();

        // Mirror CountAsyncCore's per-slot routing so per-shard
        // counts are also topology-consistent with the observed map. Without
        // this, a split mid-call would surface as a target-shard count
        // inflated by double-counted migrating slots.
        var registry = grainFactory.GetLatticeRegistry();
        var maxRetries = Math.Max(1, Options.MaxScanRetries);
        LatticeTransactionOutcomeUnavailableException? unavailableCause = null;
        var missingValues = NewMissingValueWait();

        for (int attempt = 0; attempt < maxRetries; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            unavailableCause = null;
            if (attempt > 0)
            {
                InvalidateShardMap();
                (physicalTreeId, shardMap) = await GetRoutingAsync();
                physicalShards = shardMap.GetPhysicalShardIndices();
            }

            var versionAtStart = shardMap.Version;
            var virtualShardCount = shardMap.Slots.Length;

            // Per-attempt double-checked TxRegistry snapshot - same
            // rationale as CountAsyncCore. Per-shard counts must apply
            // a single registry decision view across every shard so
            // the totals reconcile against CountAsync; snap1/snap2
            // validation prevents the InFlight->Committed transition
            // race that would otherwise produce a split observation
            // across drained vs undrained leaves, and an unverifiable
            // attempt fails closed if any leaf needed a saga decision (#3641).

            // Fast path: Version == 0 means no split has ever been persisted
            // for this tree. Use the cheap per-shard CountAsync() path and
            // confirm the map is still at Version 0 after fan-out.
            if (versionAtStart == 0L)
            {
                var fastPass = await RunRegistryVerifiedPassAsync(async () =>
                {
                    var fastTasks = new Task<int>[physicalShards.Count];
                    for (int i = 0; i < physicalShards.Count; i++)
                    {
                        var sh = GetShardGrainByIndex(physicalTreeId, physicalShards[i]);
                        // Per-shard ShardActivationRetry wrap: see
                        // SimpleSumCountAsync for the rationale.
                        fastTasks[i] = missingValues.RunAsync(
                            () => ShardActivationRetry.RunAsync(() => sh.CountAsync()));
                    }
                    await Task.WhenAll(fastTasks);
                    var fastCounts = new int[physicalShards.Count];
                    for (int i = 0; i < physicalShards.Count; i++) fastCounts[i] = fastTasks[i].Result;
                    return fastCounts;
                });
                var mapAfter = await registry.GetShardMapAsync(TreeId) ?? shardMap;
                if (mapAfter.Version != 0L) { shardMap = mapAfter; continue; }
                if (!fastPass.Accepted) { unavailableCause = fastPass.UnavailableCause; continue; }
                return fastPass.Value;
            }

            var ownedByShard = BuildOwnedSlotMap(shardMap);
            var slotPass = await RunRegistryVerifiedPassAsync(async () =>
            {
                var tasks = new Task<int>[physicalShards.Count];
                for (int i = 0; i < physicalShards.Count; i++)
                {
                    var physicalIdx = physicalShards[i];
                    var shard = GetShardGrainByIndex(physicalTreeId, physicalIdx);
                    if (!ownedByShard.TryGetValue(physicalIdx, out var owned) || owned.Length == 0)
                    {
                        tasks[i] = Task.FromResult(0);
                        continue;
                    }
                    // Per-shard ShardActivationRetry wrap: see the pass-1
                    // fan-out above for the rationale.
                    tasks[i] = DriveShardCountForSlotsAsync(
                        shard, owned, virtualShardCount, null, null, missingValues);
                }
                await Task.WhenAll(tasks);
                var counts = new int[physicalShards.Count];
                for (int i = 0; i < physicalShards.Count; i++)
                    counts[i] = tasks[i].Result;
                return counts;
            });

            var shardMapNow = await registry.GetShardMapAsync(TreeId) ?? shardMap;
            if (shardMapNow.Version != versionAtStart) continue;

            if (!slotPass.Accepted) { unavailableCause = slotPass.UnavailableCause; continue; }

            return slotPass.Value;
        }

        if (unavailableCause is not null) throw OutcomeUnavailableAfterRetries(unavailableCause);
        throw new InvalidOperationException(
            $"CountPerShardAsync exceeded {Options.MaxScanRetries} retries while topology kept changing. " +
            "Increase LatticeOptions.MaxScanRetries or reduce concurrent split activity.");
    }

    /// <summary>
    /// Lazily ensures the tree's <c>TombstoneCompactionGrain</c> has a
    /// registered reminder, on the first write this worker activation handles.
    /// Subsequent writes on the same activation are no-ops. The latch is per
    /// activation, so every new stateless worker asks once; that is safe because
    /// the compaction grain registers only when the reminder is absent and never
    /// moves an existing schedule (issue #3592).
    /// <para>
    /// The attempt is started, not awaited (#6562). Arming the reminder is a
    /// best-effort background-GC bootstrap the write itself never needs, yet it
    /// is a grain call that activates the compaction grain and reads (and may
    /// write) the reminder table. Awaited inline, a stalled compaction-grain
    /// activation or a slow reminder table under load held the caller's write
    /// for the full response timeout and failed it - a
    /// <c>ClearPolicy</c> on <c>sys-schema-policy</c> timed out after 30 s
    /// while the delete it carried was never reached. At most one attempt is in
    /// flight per activation; a failed attempt leaves the latch clear, so a
    /// later write re-attempts.
    /// </para>
    /// </summary>
    private void StartCompactionReminderEnsure()
    {
        if (_compactionEnsured || _compactionEnsureInFlight) return;
        if (Options.TombstoneGracePeriod == Timeout.InfiniteTimeSpan) return;

        // Set before the attempt starts, and cleared by the attempt itself, so a
        // synchronously-completing attempt leaves no stale in-flight latch.
        _compactionEnsureInFlight = true;
        _ = EnsureCompactionReminderAsync();
    }

    /// <summary>
    /// One compaction-reminder arming attempt, started by
    /// <see cref="StartCompactionReminderEnsure"/>. Never faults: every failure
    /// is logged and leaves <see cref="_compactionEnsured"/> clear for a later
    /// write to retry, so the un-awaited task is never an unobserved exception.
    /// </summary>
    private async Task EnsureCompactionReminderAsync()
    {
        try
        {
            await grainFactory.GetGrain<ITombstoneCompactionGrain>(TreeId).EnsureReminderAsync();
            _compactionEnsured = true;
        }
        catch (Exception ex) when (ReminderServiceReadiness.IsStillInitializing(ex))
        {
            // The Orleans reminder service initialises asynchronously after the
            // silo reaches Active, so an attempt in that startup window throws a
            // transient "still initializing". A later write (once the service is
            // up, within seconds of silo start) registers it.
            logger.LogDebug(
                "Deferred tombstone-compaction reminder registration for tree {TreeId}: reminder service still initializing; will retry on a subsequent write.",
                TreeId);
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Tombstone-compaction reminder registration for tree {TreeId} failed; the write was not affected and a subsequent write will retry.",
                TreeId);
        }
        finally
        {
            _compactionEnsureInFlight = false;
        }
    }

    /// <summary>
    /// Activates the per-tree autonomic loops: the <c>HotShardMonitorGrain</c>
    /// that splits hot shards, and the <c>ShardHealingOrchestratorGrain</c>
    /// that consolidates over-split ones. Called once from
    /// <see cref="OnActivateAsync(CancellationToken)"/> - so a tree that has
    /// stopped taking writes still arms - and again from every write path,
    /// which re-attempts an arming that lost the race with reminder-service
    /// startup. Subsequent calls are no-ops.
    /// <para>
    /// The two are bootstrapped independently rather than under one flag,
    /// because disabling adaptive splitting on a deployment whose trees are
    /// already shattered is exactly the configuration that most needs healing:
    /// gating healing on <see cref="LatticeOptions.AutoSplitEnabled"/> would
    /// leave that tree damaged forever. Each loop is a no-op when its own
    /// switch (<see cref="LatticeOptions.AutoSplitEnabled"/> and
    /// <see cref="LatticeOptions.ShardHealingEnabled"/>) is <c>false</c>.
    /// </para>
    /// <para>
    /// That independence extends to failure: an arming fault on the hot-shard
    /// monitor does not prevent the healing arming attempt. The healing attempt
    /// is made either way and the monitor's fault is then rethrown unchanged,
    /// so a caller on a write path still sees exactly the exception it saw
    /// before. Without this, one transient fault could leave a read-only tree
    /// unhealed until it next deactivated, because activation is that tree's
    /// only arming opportunity.
    /// </para>
    /// </summary>
    private async Task EnsureMonitorAsync()
    {
        if (TreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            _monitorEnsured = true;
            _healingEnsured = true;
            return;
        }

        // Armed independently, in this order, and a fault arming the first must
        // not cost this tree the second (#2187). The two are already decoupled
        // in policy - see the note above on AutoSplitEnabled - but they used to
        // be coupled in control flow, because a non-transient exception from
        // EnsureHotShardMonitorAsync propagated before healing was reached.
        // That matters most on a tree that has stopped taking writes: every
        // other call site here is a write path, so activation is its only
        // arming opportunity and the "a later operation re-attempts" mitigation
        // is unavailable. A single transient monitor fault was enough to leave
        // such a tree unhealed until it next deactivated.
        ExceptionDispatchInfo? monitorFault = null;
        try
        {
            await EnsureHotShardMonitorAsync();
        }
        catch (Exception ex)
        {
            // Captured rather than swallowed: rethrown below with its original
            // stack trace, so the operation path still surfaces it unchanged.
            monitorFault = ExceptionDispatchInfo.Capture(ex);
        }

        try
        {
            await EnsureShardHealingAsync();
        }
        catch (Exception ex) when (monitorFault is not null)
        {
            // Only reachable when both loops fault. The monitor fault is what a
            // caller sees today, when healing is never reached at all, so it
            // keeps precedence and this one is logged rather than allowed to
            // displace it - attempting healing must not reshape the exception
            // the caller already gets.
            logger.LogWarning(
                ex,
                "Arming shard healing for tree {TreeId} also failed while recovering from a hot-shard-monitor arming fault; surfacing the monitor fault.",
                TreeId);
        }

        monitorFault?.Throw();
    }

    /// <inheritdoc />
    IGrainContext IGrainBase.GrainContext => context;

    /// <summary>
    /// Arms this tree's autonomic loops when the activation starts, so a tree
    /// that has stopped taking writes still heals.
    /// <para>
    /// Every other <see cref="EnsureMonitorAsync"/> call site sits on a write
    /// path, which made arming a function of traffic shape rather than of the
    /// tree existing. A tree is over-split by a bulk ingest and may then serve
    /// reads for the rest of its life, so the trees most in need of healing
    /// were precisely the ones that never armed it. Activation is the one seam
    /// a new entry point cannot forget to annotate, which is how the gap arose:
    /// the arming call was added to the write verbs and the read verbs were
    /// never revisited.
    /// </para>
    /// <para>
    /// This does not make the operation-path calls redundant. They are the
    /// retry for an arming attempt that lost the race with the reminder
    /// service's asynchronous startup - see <see cref="EnsureShardHealingAsync"/>,
    /// which returns without latching its flag in that case - and once armed
    /// they cost a <c>bool</c> test rather than a call.
    /// </para>
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Arming never fails activation.</b> The catch here is deliberately
    /// wider than the reminder-service-transient filter the two helpers apply
    /// to themselves, because the failure modes differ in consequence rather
    /// than in kind. Arming reaches persistent grain storage
    /// (<c>HotShardMonitorGrain</c> writes its activation timestamp) and the
    /// reminder table, both of which can be transiently unavailable during silo
    /// start - exactly when activations happen. Letting that propagate would
    /// fail the activation and take the tree offline for reads and writes,
    /// trading a missing background loop for a total outage of the data the
    /// loop exists to maintain.
    /// </para>
    /// <para>
    /// Nothing is lost by swallowing it here. Neither helper latches its flag
    /// on a failed attempt, so the next operation re-attempts, and the
    /// operation-path catch is unchanged and still narrow - a non-transient
    /// arming failure surfaces to the next writer with its original shape.
    /// The activation attempt is strictly additive: it can arm a tree that
    /// would not otherwise have armed, and it cannot suppress a diagnostic
    /// that would otherwise have been raised.
    /// </para>
    /// </remarks>
    public async Task OnActivateAsync(CancellationToken cancellationToken)
    {
        _metricTreeId = await optionsResolver.ResolveMetricTreeIdAsync(TreeId);
        PrimeConfigChangeArms();

        try
        {
            await EnsureMonitorAsync();
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Failed to arm the autonomic loops for tree {TreeId} at activation; the tree still serves reads and writes and a later operation re-attempts.",
                TreeId);
        }
    }

    /// <summary>
    /// Publishes both members of the <see cref="LatticeMetrics.TagConfig"/>
    /// taxonomy on <see cref="LatticeMetrics.ConfigChanged"/> at zero for this
    /// tree (issue #2918).
    /// <para>
    /// The counter carries a bounded two-member domain and, before this, only the
    /// member that had already fired existed. A tree that has never had its
    /// publish-events override touched produced no
    /// <c>config="publish_events"</c> series at all, which scrapes identically to
    /// a build in which the call site was deleted - so a flat absence could not
    /// be read as "no such change was made", which is the only reading an
    /// operator ever wants from it.
    /// </para>
    /// <para>
    /// Activation is the seam rather than the two setters, because the two arms
    /// are armed from <em>different</em> methods: priming inside each setter
    /// would leave each arm's zero reachable only on the path that also arms it,
    /// which is the defect one layer in. The lifecycle hook is reachable for
    /// every tree that has activated, so absence means the build does not carry
    /// the instrument and nothing else.
    /// </para>
    /// <para>
    /// System trees are excluded because both setters reject them outright via
    /// <see cref="ThrowIfSystemTree()"/>: a primed arm on a tree that can never arm
    /// it would assert a measured zero for a measurement that cannot be taken.
    /// </para>
    /// <para>
    /// The issue filed this as unprimable on the grounds that
    /// <c>LatticeMetrics</c> is a static class with no silo-startup hook. That
    /// premise is too pessimistic - the instrument is emitted from a grain, and
    /// the emitting grain has a lifecycle.
    /// </para>
    /// </summary>
    private void PrimeConfigChangeArms()
    {
        if (_configChangeArmsPrimed
            || TreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            return;
        }

        _configChangeArmsPrimed = true;

        // Written out rather than looped so the priming-enrolment gate, which
        // reads literal `new KeyValuePair<string, object?>(...)` arguments on a
        // zero-valued Add, can see both arms.
        LatticeMetrics.ConfigChanged.Add(0,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagConfig, "publish_events"),
            LatticeTenantLabel.ForTree(TreeId));
        LatticeMetrics.ConfigChanged.Add(0,
            new KeyValuePair<string, object?>(LatticeMetrics.TagTree, MetricTreeId),
            new KeyValuePair<string, object?>(LatticeMetrics.TagConfig, "history_retention"),
            LatticeTenantLabel.ForTree(TreeId));
    }

    private bool _configChangeArmsPrimed;

    private async Task EnsureHotShardMonitorAsync()
    {
        if (_monitorEnsured) return;
        if (!Options.AutoSplitEnabled) { _monitorEnsured = true; return; }

        var monitor = grainFactory.GetGrain<IHotShardMonitorGrain>(TreeId);
        try
        {
            // EnsureRunningAsync is [AlwaysInterleave] by contract (#2218): the
            // monitor's own sampling pass can be the caller that births this
            // activation (its status-verb call on a quiet tree), so the monitor
            // may be mid-turn when we arm it here. Without interleaving this
            // await and that sampling turn deadlock until the 30s response
            // timeout.
            await monitor.EnsureRunningAsync();
        }
        catch (Exception ex) when (ReminderServiceReadiness.IsStillInitializing(ex))
        {
            // Same best-effort first-write bootstrap as the compaction reminder:
            // the hot-shard monitor registers its keepalive reminder, which can
            // race the reminder service's async startup init. Defer rather than
            // fail the user's write; a later write re-attempts once the service
            // is initialised.
            logger.LogDebug(
                "Deferred hot-shard-monitor activation for tree {TreeId}: reminder service still initializing; will retry on a subsequent write.",
                TreeId);
            return;
        }
        _monitorEnsured = true;
    }

    /// <summary>
    /// Lazily activates the per-tree automatic over-split healing orchestrator.
    /// <para>
    /// The bootstrap is attempted regardless of
    /// <see cref="LatticeOptions.ShardHealingEnabled"/> and the orchestrator
    /// itself no-ops when healing is off, so turning the kill switch back on
    /// takes effect without a redeploy. Turning it <em>off</em> takes effect
    /// immediately, because every sweep re-reads the option - which is the
    /// direction that matters for a kill switch.
    /// </para>
    /// </summary>
    private async Task EnsureShardHealingAsync()
    {
        if (_healingEnsured) return;

        var orchestrator = grainFactory.GetGrain<IShardHealingOrchestratorGrain>(TreeId);
        try
        {
            // EnsureRunningAsync is [AlwaysInterleave] by contract (#2218), for
            // the same reason as the hot-shard monitor: an over-split tree's
            // healing sweep can be the caller that births this activation, so the
            // orchestrator may be mid-sweep when we arm it here.
            await orchestrator.EnsureRunningAsync();
        }
        catch (Exception ex) when (ReminderServiceReadiness.IsStillInitializing(ex))
        {
            logger.LogDebug(
                "Deferred shard-healing activation for tree {TreeId}: reminder service still initializing; will retry on a subsequent write.",
                TreeId);
            return;
        }
        _healingEnsured = true;
    }

    private bool? _hasMutationObservers;

    private bool HasMutationObservers =>
        _hasMutationObservers ??=
            (services.GetService(typeof(MutationObserverDispatcher)) as MutationObserverDispatcher)?.HasObservers == true;

    private void StampRoutedIdentity(string physicalTreeId)
    {
        // The logical marker also drives retained-shard redirects. The physical
        // companion is only needed by observers; do not add a context copy when
        // that hook is unused.
        RequestContext.Set(LatticeEventConstants.RoutedLogicalTreeIdRequestContextKey, TreeId);
        if (HasMutationObservers)
        {
            RequestContext.Set(LatticeEventConstants.RoutedPhysicalTreeIdRequestContextKey, physicalTreeId);
        }

        StampRoutedIncarnation(physicalTreeId);
    }

    private string?[]? _preparedRouteKeys;
    private string? _preparedRouteKeysTreeId;

    /// <summary>
    /// Names the shard a saga prepare-phase write is dispatched to (issue
    /// #4522), so a leaf of that shard knows the stamp it mints is the
    /// prepare's original stamp. A forward to another shard inherits this
    /// route and so never matches there. Does nothing outside a prepare. The
    /// <c>{physicalTreeId}/{shardIndex}</c> strings are cached per index, so a
    /// steady-state prepare pays only the request-context write.
    /// </summary>
    private void StampPreparedRouteIfPrepared(string physicalTreeId, int shardIndex)
    {
        if (!LatticePreparedContext.Current)
            return;

        if (!string.Equals(_preparedRouteKeysTreeId, physicalTreeId, StringComparison.Ordinal))
        {
            _preparedRouteKeys = null;
            _preparedRouteKeysTreeId = physicalTreeId;
        }

        var keys = _preparedRouteKeys;
        if (keys is null || (uint)shardIndex >= (uint)keys.Length)
        {
            var grown = new string?[Math.Max(shardIndex + 1, keys?.Length ?? 0)];
            if (keys is not null)
                Array.Copy(keys, grown, keys.Length);
            keys = grown;
            _preparedRouteKeys = keys;
        }

        var routeKey = keys[shardIndex] ??= $"{physicalTreeId}/{shardIndex}";
        LatticeOriginalPrepareStampContext.StampPreparedRoute(routeKey);
    }

    private IShardRootGrain GetShardGrain(string key, RoutingInfo routing)
    {
        // Call synchronously AFTER the caller awaits routing: RequestContext
        // changes inside an async resolver would not flow back to its caller.
        StampRoutedIdentity(routing.PhysicalTreeId);
        var shardIndex = routing.Map.Resolve(key);
        StampPreparedRouteIfPrepared(routing.PhysicalTreeId, shardIndex);
        var cache = _cachedShards;
        if (cache is not null
            && ReferenceEquals(_cachedShardsTreeId, routing.PhysicalTreeId)
            && (uint)shardIndex < (uint)cache.Length
            && cache[shardIndex] is { } existing)
            return existing;
        return ResolveShardSlow(routing.PhysicalTreeId, shardIndex);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private IShardRootGrain ResolveShardSlow(string physicalTreeId, int shardIndex)
    {
        var shard = grainFactory.GetGrain<IShardRootGrain>($"{physicalTreeId}/{shardIndex}");

        // The cache holds references for the physical tree of the routing this
        // activation currently publishes, and only for it. An interleaved call
        // still holding a snapshot of another physical tree (resolved before an
        // alias swap, or after one this activation has not published yet) gets an
        // uncached reference: caching it by index alone would hand the other
        // tree's shard to every caller of the published routing.
        var published = _cachedRouting?.PhysicalTreeId;
        if (published is null || !string.Equals(published, physicalTreeId, StringComparison.Ordinal))
            return shard;
        if (!ReferenceEquals(_cachedShardsTreeId, published))
        {
            _cachedShards = null;
            _cachedShardsTreeId = published;
        }

        var cache = _cachedShards;
        if (cache is null)
        {
            // First miss: lazily size the cache to cover the largest physical
            // shard index in the active map. Every caller path reaches here
            // only after GetRoutingAsync has populated _shardMap (single-key
            // path: the caller awaits routing before GetShardGrain; fanout path:
            // GetShardGrainByIndex is invoked from inside loops keyed by
            // physicalShards, which itself comes from _shardMap). _shardMap
            // therefore must be non-null on this path. The defensive
            // `shardIndex + 1` floor is kept for crash-safety only - a
            // null _shardMap would indicate a programming error elsewhere.
            var map = _shardMap;
            int size = shardIndex + 1;
            if (map is not null)
            {
                var indices = map.GetPhysicalShardIndices();
                if (indices.Count > 0)
                {
                    var top = indices[indices.Count - 1] + 1;
                    if (top > size) size = top;
                }
            }
            cache = new IShardRootGrain?[size];
            _cachedShards = cache;
        }
        else if (shardIndex >= cache.Length)
        {
            // Unreachable in steady state: the initial allocation is sized to
            // cover every valid physical shard index in _shardMap, and the
            // map is invariant per-activation (both invalidation hooks null
            // _cachedShards alongside _shardMap, so a fresh map gets a fresh
            // cache). A larger shardIndex therefore means the map has been
            // mutated from under us - copy old entries forward into a grown
            // array so we do not silently drop previously cached references.
            var grown = new IShardRootGrain?[shardIndex + 1];
            Array.Copy(cache, grown, cache.Length);
            cache = grown;
            _cachedShards = cache;
        }
        cache[shardIndex] = shard;
        return shard;
    }

    /// <summary>
    /// Returns an <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain"/> reference for the given shard
    /// index against the resolved physical tree id. Reuses the array-keyed
    /// per-activation cache populated by <see cref="GetShardGrain"/>
    /// (cycle 11) so multi-shard fanout sites - bulk batch, cursor, range
    /// scan, k-way-merge - that already have <c>physicalTreeId</c> and
    /// <c>shardIndex</c> in hand do not pay the
    /// <c>GetGrain&lt;IShardRootGrain&gt;(string)</c> materialisation cost on
    /// any repeat-shard hit, even when consecutive calls alternate across
    /// distinct shards. Cache invalidation is shared with
    /// <see cref="GetShardGrain"/>: <see cref="TryInvalidateStaleAlias()"/>
    /// and <see cref="InvalidateShardMap"/> both null the array.
    /// </summary>
    private IShardRootGrain GetShardGrainByIndex(string physicalTreeId, int shardIndex)
    {
        // See GetShardGrain: stamp the routed identity on every
        // fan-out shard resolution too, so scans and multi-shard writes carry
        // the same self-heal signal to a retained shard.
        StampRoutedIdentity(physicalTreeId);
        StampPreparedRouteIfPrepared(physicalTreeId, shardIndex);

        var cache = _cachedShards;
        if (cache is not null
            && ReferenceEquals(_cachedShardsTreeId, physicalTreeId)
            && (uint)shardIndex < (uint)cache.Length
            && cache[shardIndex] is { } existing)
            return existing;
        return ResolveShardSlow(physicalTreeId, shardIndex);
    }

    /// <summary>
    /// Returns the routing context for this tree: the resolved physical tree
    /// ID and the effective <see cref="ShardMap"/>. Both are cached for the
    /// lifetime of this activation and invalidated together by
    /// <see cref="TryInvalidateStaleAlias()"/> when a downstream shard reports
    /// the tree as deleted.
    /// </summary>
    public ValueTask<RoutingInfo> GetRoutingAsync(CancellationToken cancellationToken = default)
    {
        // NOTE: intentionally NOT guarded - `GetRoutingAsync` is called by the
        // library's own internal coordinator grains (saga compensation, stats,
        // cursor) which sometimes resolve routing for their owning tree before
        // dispatching further internal calls. It does not read or mutate user
        // data; the shard grains enforce the real boundary on reads/writes.
        cancellationToken.ThrowIfCancellationRequested();
        if (LatticeBootstrapShadowRouteContext.TryGetPhysicalTreeId(TreeId, out var shadowTreeId))
            return GetBootstrapShadowRoutingAsync(shadowTreeId, cancellationToken);

        if (ReplicationApplyScope.IsActive)
            return GetReplicationApplyRoutingAsync(cancellationToken);

        var cached = _cachedRouting;
        if (cached is not null)
        {
            // Issue #4593: a replication apply must re-check a copy it has not
            // yet seen open, even on the cached fast path.
            if (ReplicationApplyScope.IsActive)
                return CheckCopyReceive(cached);
            return new ValueTask<RoutingInfo>(cached);
        }
        return GetRoutingSlowAsync(cancellationToken);
    }

    private async ValueTask<RoutingInfo> GetReplicationApplyRoutingAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var shadowTreeId = ReplicationApplyScope.IsBootstrapShadowBypassed
            ? null
            : await grainFactory.GetGrain<ITreeResizeGrain>(TreeId).GetBootstrapCopyTreeIdAsync();
        if (shadowTreeId is not null)
        {
            return await GetBootstrapShadowRoutingAsync(shadowTreeId, cancellationToken);
        }

        var cached = _cachedRouting;
        if (cached is not null)
        {
            return await CheckCopyReceive(cached);
        }

        return await GetRoutingSlowAsync(cancellationToken);
    }

    private async ValueTask<RoutingInfo> GetBootstrapShadowRoutingAsync(
        string physicalTreeId,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var entry = await grainFactory.GetLatticeRegistry().GetEntryAsync(physicalTreeId);
        if (entry is null)
            throw new InvalidOperationException(
                $"Bootstrap shadow tree '{physicalTreeId}' for logical tree '{TreeId}' is not registered.");

        var map = entry.ShardMap ?? ShardMap.GetOrCreateDefaultShared(
            LatticeConstants.DefaultVirtualShardCount,
            entry.ShardCount is > 0 and var pinned ? pinned : LatticeConstants.DefaultShardCount);
        var routing = new RoutingInfo(physicalTreeId, map);
        return ReplicationApplyScope.IsActive ? await CheckCopyReceive(routing) : routing;
    }

    /// <summary>
    /// Force-refresh overload. When <paramref name="forceRefresh"/> is
    /// <see langword="true"/>, invalidates the cached
    /// <see cref="ShardMap"/>, the cached resolved physical tree id
    /// (alias), and the <see cref="RoutingInfo"/> snapshot on this
    /// activation before re-resolving. Clearing the alias too is
    /// essential for callers using this hook to escape a
    /// <see cref="StaleTreeRoutingException"/> retry loop after an
    /// online resize or other alias cutover swapped the alias - if only the shard
    /// map were invalidated, the next resolve would still hand back
    /// the same stale physical tree id and the caller would spin
    /// against the same throw indefinitely. External saga coordinators
    /// use this overload to break out of stale-routing retry loops
    /// that the <c>StatelessWorker</c> activation's per-instance
    /// cache would otherwise sustain.
    /// </summary>
    public ValueTask<RoutingInfo> GetRoutingAsync(bool forceRefresh, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (forceRefresh)
        {
            // A forced refresh is how a caller that addressed shards directly
            // escapes a stale-routing fault, so the map it held is the one a
            // shard refused: record it for the alias-routing repair (#6089).
            var refusedVersion = _cachedRouting?.Map.Version;

            // Clear the alias too - a caller invoking forceRefresh:true is
            // by definition trying to escape a StaleTreeRoutingException
            // retry loop, which is an alias-level concern. Without this
            // the next resolve hands back the cached alias and the
            // caller spins against the same stale physical tree id.
            TryInvalidateStaleAlias();
            InvalidateShardMap();
            // A stateless-worker sibling may have served the refused map, so a
            // refresh with no map of its own to compare checks unconditionally.
            _staleRoutingMapVersion = refusedVersion ?? AnyRefusedMapVersion;
        }
        return GetRoutingAsync(cancellationToken);
    }

    private async ValueTask<RoutingInfo> GetRoutingSlowAsync(CancellationToken cancellationToken)
    {
        // The physical tree and the map that addresses its shards are resolved
        // together from ONE registry row and cached as one pair; every
        // invalidation drops both. Resolving them separately - or refreshing only
        // the map after a stale-shard signal while the alias stayed cached - let
        // an alias swap pair one copy with another copy's map, and nothing ever
        // signalled that pair as stale again (torn reads that never healed).
        string physicalTreeId;
        ShardMap? shardMap = null;
        int? shardCount = null;
        var registered = false;
        Guid? incarnation = null;
        var epoch = _routingEpoch;
        if (TreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
        {
            // System trees (e.g. _lattice_trees) must not resolve aliases - the
            // registry itself is backed by an ILattice tree, so a registry read
            // here would create a circular call chain and deadlock.
            physicalTreeId = TreeId;
        }
        else
        {
            var registry = grainFactory.GetLatticeRegistry();
            var entry = await registry.GetEntryAsync(TreeId);

            // A shard refused the map just read back unchanged: on an aliased
            // tree that can be routing a pre-#6083 healing fold left behind,
            // which no refresh clears. Repair it, then read the repaired row.
            if (_staleRoutingMapVersion is { } staleVersion)
            {
                _staleRoutingMapVersion = null;
                if (entry is { PhysicalTreeId: not null, ShardMap: { } staleMap }
                    && (staleMap.Version == staleVersion || staleVersion == AnyRefusedMapVersion)
                    && await TryRepairAliasFoldRoutingAsync(entry))
                {
                    entry = await registry.GetEntryAsync(TreeId);
                }

                // Addressed by an aliased tree's copy, whose own row a split or
                // fold committed between #6083 and #6089 left behind (#6089):
                // bring it into line with the owner's row, then read it again.
                else if (entry is { PhysicalTreeId: null, DerivedFrom: { } owner, ShardMap: { } copyMap }
                    && (copyMap.Version == staleVersion || staleVersion == AnyRefusedMapVersion)
                    && !string.Equals(owner, TreeId, StringComparison.Ordinal)
                    && await TrySyncAliasTargetRoutingAsync(registry, owner, entry))
                {
                    entry = await registry.GetEntryAsync(TreeId);
                }
            }

            physicalTreeId = entry?.PhysicalTreeId ?? TreeId;
            shardMap = entry?.ShardMap;
            shardCount = entry?.ShardCount;
            registered = entry is not null;

            // A tree re-created after a purge is routed under its incarnation
            // (issue #6903), on a tree id instance of this pair's own, so a call
            // is stamped only through the snapshot that carries it.
            incarnation = RoutedIncarnation.Of(entry, TreeId);
            if (incarnation is not null)
            {
                physicalTreeId = new string(TreeId.AsSpan());
            }
        }

        if (shardMap is null)
        {
            // A pure read (issue #4219): routing observes the tree and never
            // registers it. The default map for a tree with no row uses the
            // default shard count, which is exactly what registering it pins; a
            // registered tree's pin comes from the same entry the alias was read
            // from. System trees never have a custom shard map.
            if (!registered && TreeId.StartsWith(LatticeConstants.SystemTreePrefix, StringComparison.Ordinal))
            {
                shardCount = (await optionsResolver.ResolveIfRegisteredAsync(TreeId))?.ShardCount;
            }

            shardMap = ShardMap.GetOrCreateDefaultShared(
                LatticeConstants.DefaultVirtualShardCount,
                shardCount is > 0 and var pinned ? pinned : LatticeConstants.DefaultShardCount);
        }

        var routing = new RoutingInfo(physicalTreeId, shardMap) { AnsweredAt = HybridLogicalClock.Tick(HybridLogicalClock.Zero) };

        // Calls that touch routing can interleave on this activation, so a slower
        // resolve can finish after a newer one. Publish only when no invalidation
        // has happened since this resolve started and nothing newer is already
        // published: every alias swap re-versions the map above the row's
        // previous one, so a lower version is an older registry row. The caller
        // still gets the pair it read, which is self-consistent either way.
        var published = _cachedRouting;
        if (RoutingPairPublishGate.ShouldPublish(epoch, _routingEpoch, published?.Map.Version, shardMap.Version))
        {
            if (published is not null
                && !string.Equals(published.PhysicalTreeId, physicalTreeId, StringComparison.Ordinal))
            {
                _cachedShards = null;
                _cachedShardsTreeId = null;
            }

            _physicalTreeId = physicalTreeId;
            _shardMap = shardMap;
            _cachedRouting = routing;
            _cachedIncarnation = incarnation;
        }

        if (ReplicationApplyScope.IsActive)
        {
            return await CheckCopyReceive(routing);
        }

        return routing;
    }

    /// <inheritdoc />
    public async Task<TreeDiagnosticReport> DiagnoseAsync(bool deep = false, CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();

        // A diagnostic report is a whole-tree read: it carries the tree's total
        // live-key and tombstone counts, its physical and virtual shard counts, a
        // per-shard key-distribution breakdown, and its recent split activity - a
        // volumetric and write-activity profile of data the caller may not be
        // able to read a single key of. This call previously performed no gate
        // call at all, so any caller able to address the grain could profile any
        // nameable tree (and, with tenancy on, any other tenant's tree). Gated
        // exactly as the external `LatticeTreeAdmin` facade already gates the
        // same report, so a filtered (prefix) allow is refused rather than
        // narrowed: a per-shard count aggregate cannot be pruned per key without
        // still disclosing the keys it counted.
        await EnforceWholeTreeAsync(LatticeOperation.Read, cancellationToken);

        var stats = grainFactory.GetGrain<ILatticeStats>(TreeId);
        return await stats.GetReportAsync(deep, cancellationToken);
    }

    /// <inheritdoc />
    public async Task<TreeStorageUsageReport> GetStorageUsageAsync(CancellationToken cancellationToken = default)
    {
        ThrowIfSystemTree();
        cancellationToken.ThrowIfCancellationRequested();

        // Storage usage is the same class of whole-tree disclosure as
        // DiagnoseAsync - live keys plus the leaf-state, snapshot, WAL-retained
        // and total byte footprint - and was likewise ungated. Internal consumers
        // are unaffected: the admission write-guard, LatticeAdminGrain, the
        // usage poller, and tenant metering all dial ILatticeStorageUsage
        // directly rather than through this facade, and the usage grain's only
        // callback into the facade is GetRoutingAsync, which stays ungated by
        // design - so there is no re-entrancy path through this gate.
        await EnforceWholeTreeAsync(LatticeOperation.Read, cancellationToken);

        var usage = grainFactory.GetGrain<ILatticeStorageUsage>(TreeId);
        return await usage.GetReportAsync(forceRefresh: false, cancellationToken);
    }

    /// <summary>
    /// Linear backoff applied inside <see cref="RetryOnStaleRoutingAsync{TResult, TState}(TState, Func{TState, Task{TResult}}, CancellationToken)"/>
    /// (and its void overload) between consecutive
    /// <see cref="ShardActivationTimeoutException"/> retries. The seed
    /// timeout itself is the dominant per-attempt cost (~15 s default);
    /// the backoff exists so the next attempt does not slam into the same
    /// not-yet-visible activation immediately. Aligned with the per-attempt
    /// shape used by the standalone <see cref="ShardActivationRetry"/>
    /// helper consumed by operators (e.g. <see cref="ReshardAsync"/>) that
    /// do not route through the stale-routing envelope.
    /// </summary>
    private static readonly TimeSpan ShardActivationRetryBackoff = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Returns <c>true</c> if the cached alias was stale and has been invalidated,
    /// allowing a retry with a fresh resolution. Returns <c>false</c> if no alias
    /// was cached (meaning the tree is genuinely deleted, not a stale alias).
    /// Used as a <c>when</c> filter in catch clauses.
    /// </summary>
    private bool TryInvalidateStaleAlias()
    {
        if (_physicalTreeId is null) return false;
        _physicalTreeId = null;
        _shardMap = null;
        _cachedShards = null;
        _cachedShardsTreeId = null;
        _cachedRouting = null;
        _cachedIncarnation = null;
        _routingEpoch++;
        return true;
    }

    /// <summary>
    /// The stale-alias overload used by the broad
    /// <see cref="InvalidOperationException"/> catch clauses, which cannot name
    /// the condition they mean. Those clauses exist to absorb the framework
    /// <see cref="InvalidOperationException"/> raised when a cached alias points
    /// at a deleted physical tree; a Lattice exception that merely happens to
    /// derive from the same base is a different condition entirely, and
    /// discarding the whole routing cache and re-fanning out is remediation
    /// chosen for a fault that did not occur.
    /// <para>
    /// <see cref="LatticeSaturatedException"/> is the worked example: it reports
    /// write-ahead-log back-pressure and asks the caller to slow down, so
    /// absorbing it here converts one refused write into a full cache discard
    /// plus a full re-fanout - amplification proportional to shard count, applied
    /// at precisely the moment the tree is already saturated.
    /// </para>
    /// <para>
    /// Returns <c>false</c> without touching cached routing state when
    /// <paramref name="fault"/> carries <see cref="ILatticeDomainFault"/>, so the
    /// exception propagates to the caller who can act on it. Dedicated clauses
    /// that catch a domain exception <i>by its own type</i> are unaffected and
    /// remain the correct way to handle one deliberately.
    /// </para>
    /// <para>
    /// <see cref="LatticeTreePurgedException"/> is the one domain fault these
    /// clauses still absorb: it means a call reached a purged physical copy, and
    /// refreshing the cached alias is exactly the remedy (issue #4503).
    /// </para>
    /// </summary>
    private bool TryInvalidateStaleAlias(Exception fault) =>
        IsStaleAliasFault(fault) && TryInvalidateStaleAlias();

    private static bool IsStaleAliasFault(Exception fault) =>
        fault is not ILatticeDomainFault || fault is LatticeTreePurgedException;

    /// <summary>
    /// Invalidates the cached <see cref="ShardMap"/> so the next routing call
    /// re-resolves it. Used by <see cref="StaleShardRoutingException"/>
    /// catch clauses to force a fresh map fetch on retry after an adaptive
    /// shard split has remapped virtual slots to a new physical shard.
    /// The re-resolve reads the alias again together with the map, from the
    /// same registry row, so a map written by an alias swap is never paired
    /// with the physical tree the activation cached before it. The cached
    /// physical tree id is left in place only as the "was resolved" marker
    /// <see cref="TryInvalidateStaleAlias()"/> keys on.
    /// Always returns <c>true</c> so it can be used as a <c>when</c> filter.
    /// </summary>
    private bool InvalidateShardMap()
    {
        _staleRoutingMapVersion = _cachedRouting?.Map.Version;
        _shardMap = null;
        _cachedShards = null;
        _cachedShardsTreeId = null;
        _cachedRouting = null;
        _cachedIncarnation = null;
        _routingEpoch++;
        return true;
    }

    /// <summary>
    /// Version of the map a shard just refused as stale, recorded by
    /// <see cref="InvalidateShardMap"/> and consumed by the next routing resolve.
    /// When that resolve reads back the same version for an aliased tree, a
    /// refresh cannot help, and the resolve checks for routing a pre-#6083 fold
    /// left behind (<see cref="AliasFoldRoutingRepair"/>).
    /// </summary>
    private long? _staleRoutingMapVersion;

    /// <summary>
    /// <see cref="_staleRoutingMapVersion"/> for a forced refresh on an activation
    /// that held no map: the refused map is unknown, so any version is checked.
    /// </summary>
    private const long AnyRefusedMapVersion = long.MinValue;

    /// <summary>
    /// <see cref="Environment.TickCount64"/> of this activation's last
    /// <see cref="AliasFoldRoutingRepair"/> attempt, so a burst of stale-routing
    /// retries costs at most one check per <see cref="AliasRoutingRepairInterval"/>.
    /// </summary>
    private long _lastAliasRoutingRepairTicks = long.MinValue;

    private static readonly TimeSpan AliasRoutingRepairInterval = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Runs <see cref="AliasFoldRoutingRepair"/> for this tree, at most once per
    /// <see cref="AliasRoutingRepairInterval"/> per activation, and reports
    /// whether it re-pointed any slot. Never faults: the caller is a routing
    /// resolve on behalf of a user operation, which the stale-routing retry
    /// bounds regardless.
    /// </summary>
    private async Task<bool> TryRepairAliasFoldRoutingAsync(State.TreeRegistryEntry entry)
    {
        if (!TryEnterAliasRoutingRepair()) return false;
        try
        {
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                var outcome = await AliasFoldRoutingRepair.RepairAsync(grainFactory, TreeId, entry, logger);
                return outcome.SlotsRepaired > 0;
            }
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "Checking tree {TreeId} for routing left behind by an alias-target fold failed.", TreeId);
            return false;
        }
    }

    /// <summary>
    /// For a router addressed by a derived copy's own id: brings the copy's row
    /// into line with its owner's when the owner aliases it
    /// (<see cref="AliasFoldRoutingRepair.RepairAsync"/>, issue #6089), reusing the
    /// copy's row the caller already read, so the check costs one owner-row read,
    /// under the same per-activation throttle as
    /// <see cref="TryRepairAliasFoldRoutingAsync"/>. Never faults.
    /// </summary>
    private async Task<bool> TrySyncAliasTargetRoutingAsync(ILatticeRegistry registry, string owner, State.TreeRegistryEntry copyEntry)
    {
        if (!TryEnterAliasRoutingRepair()) return false;
        try
        {
            using (LatticeAccessGateContext.EnterSystemOrigin())
            {
                var ownerEntry = await registry.GetEntryAsync(owner);
                if (!string.Equals(ownerEntry?.PhysicalTreeId, TreeId, StringComparison.Ordinal)) return false;
                var outcome = await AliasFoldRoutingRepair.RepairAsync(grainFactory, owner, ownerEntry, logger, copyEntry);
                return outcome.CopySynced;
            }
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "Bringing copy {TreeId} into line with tree {Owner}'s routing failed.", TreeId, owner);
            return false;
        }
    }

    private bool TryEnterAliasRoutingRepair()
    {
        var now = Environment.TickCount64;
        if (_lastAliasRoutingRepairTicks != long.MinValue
            && now - _lastAliasRoutingRepairTicks < (long)AliasRoutingRepairInterval.TotalMilliseconds)
        {
            return false;
        }

        _lastAliasRoutingRepairTicks = now;
        return true;
    }

    /// <summary>
    /// Deadline-bounded stale-routing retry loop used by every per-key
    /// public surface method (<see cref="GetAsync(string, CancellationToken)"/>,
    /// <see cref="SetAsync(string, byte[], CancellationToken)"/>, etc.) and
    /// by the replication apply surface. A single retry is insufficient
    /// because an adaptive shard split intentionally orders the source-side
    /// Reject transition before the registry's <c>ShardMap</c> flip (see
    /// <c>TreeShardSplitGrain.SwapAsync</c>), opening a one-RPC window in
    /// which a fresh map fetch still returns the pre-flip map and the
    /// retry hits the same Reject-phase source. The wall-clock budget
    /// (<see cref="StaleRoutingWriteRetryBudget"/>) absorbs that window
    /// and any cascading reshard storm, while still surfacing the original
    /// throw if the topology never quiesces. A write refused again on a map, or by
    /// a copy of the tree, that has not changed since waits before it is retried
    /// (issue #7018); see
    /// <see cref="RefusedCallRetry"/>.
    /// <para>
    /// The <see cref="InvalidOperationException"/> catch keeps the
    /// pre-existing single-retry semantics from <c>SetAsyncCore</c>: it is
    /// typically permanent (tree deleted, alias removed) and looping on it
    /// would mask deletion semantics and trip Orleans' default response
    /// timeout. A deleted tree therefore surfaces on the second throw, not
    /// after the full budget elapses.
    /// </para>
    /// <para>
    /// The <typeparamref name="TState"/> parameter is the BCL anti-closure
    /// pattern (mirrors <see cref="System.Threading.LazyInitializer"/> and
    /// <see cref="System.Collections.Concurrent.ConcurrentDictionary{TKey, TValue}.GetOrAdd{TArg}(TKey, Func{TKey, TArg, TValue}, TArg)"/>):
    /// callers pass per-invocation data through <paramref name="state"/>
    /// (typically a value-tuple capturing <c>this</c> plus the method's
    /// parameters) so the lambda passed as <paramref name="operation"/>
    /// can be declared <c>static</c> and Roslyn cache its
    /// <see cref="Func{T, TResult}"/> instance as a singleton on first
    /// use. Compared to the historic <c>async () =&gt; { ... }</c> shape
    /// this eliminates one <see cref="Func{T}"/> delegate object and one
    /// <c>&lt;&gt;c__DisplayClass*</c> closure object per call on the
    /// success path; the inner lambda's async state machine box is the
    /// only residual heap allocation imposed by the retry envelope, and
    /// callers on the hottest paths
    /// (<see cref="GetAsyncCore"/> / <see cref="SetAsyncCore"/> /
    /// <see cref="ExistsAsyncCore"/> / <see cref="GetWithVersionAsync"/>)
    /// inline the loop directly to elide that residual too.
    /// </para>
    /// </summary>
    private async Task<TResult> RetryOnStaleRoutingAsync<TResult, TState>(
        TState state,
        Func<TState, Task<TResult>> operation,
        CancellationToken cancellationToken)
    {
        var deadline = DateTime.UtcNow + StaleRoutingWriteRetryBudget;
        var refused = new RefusedCallRetry();
        var invalidOpRetried = false;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                return await operation(state);
            }
            catch (StaleShardRoutingException stale)
            {
                if (DateTime.UtcNow >= deadline) throw;
                InvalidateShardMap();
                await Task.Delay(refused.NextPause(_physicalTreeId, _staleRoutingMapVersion, stale.IsForwardRefusal, deadline - DateTime.UtcNow), cancellationToken);
            }
            catch (StaleTreeRoutingException)
            {
                if (DateTime.UtcNow >= deadline) throw;
                var refusedTreeId = _physicalTreeId;
                if (!TryInvalidateStaleAlias()) throw;
                await Task.Delay(refused.NextPause(refusedTreeId, deadline - DateTime.UtcNow), cancellationToken);
            }
            catch (ShardActivationTimeoutException)
            {
                // Seed-timeout is by design retriable - every cross-grain
                // step in the shard-root activation seed is idempotent on
                // retry. Absorb it into the existing wall-clock budget so
                // operators do not observe the typed surface during normal
                // cold-start races. A backoff between attempts keeps the
                // retry from slamming into the same not-yet-visible
                // activation immediately.
                if (DateTime.UtcNow >= deadline) throw;
                await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
            }
            catch (Exception ex) when (ShardActivationRetry.IsTransientSiloChurn(ex))
            {
                // The target activation's host is restarting, draining, or
                // has just left the cluster (SiloUnavailableException, or a
                // forward-to-deactivating rejection). The Orleans directory
                // re-places the activation on retry, so absorb the
                // membership-convergence artifact within the same wall-clock
                // budget with a backoff rather than surfacing it.
                if (DateTime.UtcNow >= deadline) throw;
                await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
            }
            catch (InvalidOperationException ex)
            {
                if (invalidOpRetried) throw;
                if (!TryInvalidateStaleAlias(ex)) throw;
                invalidOpRetried = true;
            }
        }
    }

    /// <summary>
    /// Non-generic overload of <see cref="RetryOnStaleRoutingAsync{TResult, TState}(TState, Func{TState, Task{TResult}}, CancellationToken)"/>
    /// for operations that do not produce a value. Duplicates the loop
    /// body rather than wrapping the generic version in a sentinel
    /// closure so the void path takes no extra closure allocation. See
    /// the generic overload for the <typeparamref name="TState"/>
    /// anti-closure rationale.
    /// </summary>
    private async Task RetryOnStaleRoutingAsync<TState>(
        TState state,
        Func<TState, Task> operation,
        CancellationToken cancellationToken)
    {
        var deadline = DateTime.UtcNow + StaleRoutingWriteRetryBudget;
        var refused = new RefusedCallRetry();
        var invalidOpRetried = false;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await operation(state);
                return;
            }
            catch (StaleShardRoutingException stale)
            {
                if (DateTime.UtcNow >= deadline) throw;
                InvalidateShardMap();
                await Task.Delay(refused.NextPause(_physicalTreeId, _staleRoutingMapVersion, stale.IsForwardRefusal, deadline - DateTime.UtcNow), cancellationToken);
            }
            catch (StaleTreeRoutingException)
            {
                if (DateTime.UtcNow >= deadline) throw;
                var refusedTreeId = _physicalTreeId;
                if (!TryInvalidateStaleAlias()) throw;
                await Task.Delay(refused.NextPause(refusedTreeId, deadline - DateTime.UtcNow), cancellationToken);
            }
            catch (ShardActivationTimeoutException)
            {
                // See the generic overload for the rationale: seed-timeout
                // is retriable by construction; absorb within the wall-clock
                // budget with a per-attempt backoff.
                if (DateTime.UtcNow >= deadline) throw;
                await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
            }
            catch (Exception ex) when (ShardActivationRetry.IsTransientSiloChurn(ex))
            {
                // The target activation's host is restarting, draining, or
                // has just left the cluster (SiloUnavailableException, or a
                // forward-to-deactivating rejection). The Orleans directory
                // re-places the activation on retry, so absorb the
                // membership-convergence artifact within the same wall-clock
                // budget with a backoff rather than surfacing it.
                if (DateTime.UtcNow >= deadline) throw;
                await Task.Delay(ShardActivationRetryBackoff, cancellationToken);
            }
            catch (InvalidOperationException ex)
            {
                if (invalidOpRetried) throw;
                if (!TryInvalidateStaleAlias(ex)) throw;
                invalidOpRetried = true;
            }
        }
    }

    /// <summary>
    /// Computes a stable shard index for the given key using XxHash32.
    /// Provided for backward compatibility; new routing should go through
    /// the per-tree <see cref="ShardMap"/> via <see cref="Orleans.Lattice.BPlusTree.Grains.LatticeGrain.GetRoutingAsync(System.Threading.CancellationToken)"/>.
    /// </summary>
    internal static int GetShardIndex(string key, int shardCount) =>
        LatticeSharding.GetShardIndex(key, shardCount);

    /// <summary>
    /// Pair of <see cref="Orleans.Lattice.BPlusTree.ITxRegistryGrain.SnapshotAsync"/> result and
    /// the matching <see cref="Orleans.Lattice.BPlusTree.ITxRegistryGrain.GetDecisionsRevisionAsync"/>
    /// reading captured in the same call window. The revision lets the
    /// double-checked retry replace its snap2 dictionary fetch with the
    /// cheap revision probe (see
    /// <see cref="ClassifySnap2Async"/>): when the registry's
    /// <em>post</em>-fan-out revision equals the snap1 revision, no
    /// decision mutation occurred and snap1 is provably authoritative.
    /// </summary>
    private readonly record struct RegistrySnapshotPair(
        Dictionary<Guid, TxStatus>? Snap,
        long Revision,
        bool Available = true);

    /// <summary>
    /// Fetches a single per-tree <see cref="ITxRegistryGrain"/> decision
    /// snapshot. Used by multi-shard read fan-outs in concert with
    /// <see cref="ClassifySnap2Async"/> to implement a double-checked
    /// snapshot retry: pre-fetch (snap1) is stamped onto the ambient
    /// <see cref="LatticeRegistrySnapshotContext"/> for the lifetime of
    /// the fan-out so every leaf applies the same registry decision
    /// view; post-fetch (snap2) is compared against snap1 to detect any
    /// <see cref="TxStatus.InFlight"/>-&gt;<see cref="TxStatus.Committed"/>
    /// transition that raced the fan-out and would otherwise produce
    /// a split observation across drained vs undrained leaves.
    /// <para>
    /// Issue #3641: a registry <b>transport</b> failure returns a pair with
    /// <see cref="RegistrySnapshotPair.Available"/> <see langword="false"/>.
    /// The caller must then fan out under
    /// <see cref="LatticeRegistrySnapshotContext.BeginUnavailableScope"/>, never
    /// under a null snapshot: a null snapshot means "no scope", which let each
    /// leaf resolve its own prepares at its own moment - no single view, and a
    /// torn read. Any other registry fault propagates, and cancellation is never
    /// swallowed.
    /// </para>
    /// <para>
    /// Returns a <see cref="RegistrySnapshotPair"/> carrying both the
    /// decision dictionary and the registry's monotonic decisions
    /// revision; the revision feeds the post-fan-out
    /// <see cref="ClassifySnap2Async"/> cheap-probe stability check.
    /// </para>
    /// </summary>
    private async ValueTask<RegistrySnapshotPair> FetchRegistrySnapshotAsync()
    {
        try
        {
            // Single atomic RPC returns both the dict and the revision
            // captured in the same registry turn, so the (Snap,
            // Revision) pair is guaranteed self-consistent. A sequential
            // (SnapshotAsync, GetDecisionsRevisionAsync) pair would
            // admit a writer-interleave skew: SnapshotAsync runs under
            // the turn token (no AlwaysInterleave), but a writer's
            // turn could complete fully between the two calls and
            // produce a snapshot reflecting revision N alongside a
            // probe reading N+1 - a "false stable" hazard the
            // post-fan-out probe cannot detect.
            //
            // With the registry sharded (issue #3501) the pair is the union of
            // every shard's self-consistent pair and the sum of their revisions;
            // concurrent reads on this silo share one round through the
            // coalescer (a pre-fan-out snapshot may be shared freely, see
            // TxRegistryReadCoalescer).
            var coalescer = RegistryReadCoalescer;
            var pair = coalescer is not null
                ? await coalescer.GetSnapshotAsync(TreeId)
                : await TxRegistryFanOut.SnapshotWithRevisionAsync(grainFactory, TreeId);
            return new RegistrySnapshotPair(pair.Decisions, pair.Revision);
        }
        catch (Exception ex) when (TxRegistryTransportFault.IsTransportFailure(ex))
        {
            return new RegistrySnapshotPair(null, 0L, Available: false);
        }
    }

    /// <summary>
    /// Enters the registry scope a fan-out attempt runs under: the captured
    /// snapshot when <paramref name="snap1Pair"/> is available, otherwise the
    /// "snapshot unavailable" marker (issue #3641).
    /// </summary>
    private static IDisposable BeginRegistryScope(in RegistrySnapshotPair snap1Pair, bool strict) =>
        strict || !snap1Pair.Available
            ? LatticeRegistrySnapshotContext.BeginUnavailableScope()
            : LatticeRegistrySnapshotContext.BeginScope(snap1Pair.Snap);

    /// <summary>
    /// Runs one registry-verified fan-out pass for a read whose fan-out is
    /// expressed as a delegate (the counts): fetches snap1, fans out under it,
    /// classifies the post-fan-out stability, and - when stability is
    /// <see cref="ReaderStabilityVerdict.Unverifiable"/> - re-runs the fan-out
    /// once under the "snapshot unavailable" marker, whose completion proves no
    /// leaf resolved a prepared key (issue #3641). The accept/retry rule is
    /// <see cref="ReaderStabilityGate.Decide"/>. A strict pass that reaches a
    /// prepared key reports the typed exception as the retry's cause.
    /// <para>
    /// Not used by <c>GetManyAsyncCore</c>, which inlines the same sequence to
    /// keep the batch-read hot path free of the delegate and closure.
    /// </para>
    /// </summary>
    private async Task<RegistryVerifiedPass<T>> RunRegistryVerifiedPassAsync<T>(Func<Task<T>> fanOut)
    {
        var snap1Pair = await FetchRegistrySnapshotAsync();
        if (snap1Pair.Available)
        {
            T value;
            using (LatticeRegistrySnapshotContext.BeginScope(snap1Pair.Snap))
            {
                value = await fanOut();
            }

            // Whether a leaf resolved a prepared key under a snapshot is not
            // observable here, so the rule is fed the conservative answer.
            var verdict = await ClassifySnap2Async(snap1Pair.Snap, snap1Pair.Revision);
            if (ReaderStabilityGate.Decide(verdict, resolvedPreparedKey: true) == ReaderAttemptDecision.Accept)
            {
                return new RegistryVerifiedPass<T>(true, value, null);
            }

            if (verdict != ReaderStabilityVerdict.Unverifiable)
            {
                return new RegistryVerifiedPass<T>(false, default!, null);
            }
        }

        try
        {
            T value;
            using (LatticeRegistrySnapshotContext.BeginUnavailableScope())
            {
                value = await fanOut();
            }

            // Completing under the marker proves no leaf resolved a prepared key.
            var accepted = ReaderStabilityGate.Decide(
                ReaderStabilityVerdict.Unverifiable, resolvedPreparedKey: false) == ReaderAttemptDecision.Accept;
            return new RegistryVerifiedPass<T>(accepted, value, null);
        }
        catch (LatticeTransactionOutcomeUnavailableException ex)
        {
            return new RegistryVerifiedPass<T>(false, default!, ex);
        }
    }

    /// <summary>
    /// The outcome of <see cref="RunRegistryVerifiedPassAsync"/>: whether the
    /// pass is accepted, its value when it is, and - when a strict pass reached a
    /// prepared key - the typed exception that is the retry's cause.
    /// </summary>
    private readonly record struct RegistryVerifiedPass<T>(
        bool Accepted,
        T Value,
        LatticeTransactionOutcomeUnavailableException? UnavailableCause);

    /// <summary>
    /// Throws the typed exception for a multi-key read whose snapshot retry
    /// budget was exhausted because the registry was unavailable and the read
    /// depended on it (issue #3641).
    /// </summary>
    private LatticeTransactionOutcomeUnavailableException OutcomeUnavailableAfterRetries(
        LatticeTransactionOutcomeUnavailableException cause) =>
        LatticeTransactionOutcomeUnavailableException.Create(
            TreeId, key: null, cause.KeyCount, cause.TransactionIds, cause);

    /// <summary>
    /// Cheap-probe replacement for the post-fan-out snap2 dictionary
    /// fetch. Issues a single
    /// <see cref="Orleans.Lattice.BPlusTree.ITxRegistryGrain.GetDecisionsRevisionAsync"/> RPC and
    /// returns <see cref="ReaderStabilityVerdict.Stable"/> when the returned
    /// revision equals the captured <paramref name="snap1Revision"/> - in that
    /// case the registry's Decisions map provably did not mutate during the
    /// fan-out, so <paramref name="snap1"/> is still authoritative and
    /// no second dictionary serialization is required. On revision
    /// mismatch the method falls through to a full
    /// <see cref="Orleans.Lattice.BPlusTree.ITxRegistryGrain.SnapshotAsync"/> fetch and applies
    /// <see cref="ReaderStabilityGate.ClassifySnapshot"/>.
    /// <para>
    /// Issue #3641: a transport failure of either call yields
    /// <see cref="ReaderStabilityVerdict.Unverifiable"/>, never "stable". Any
    /// other fault propagates.
    /// </para>
    /// <para>
    /// Multi-silo safe: the probe is still a grain RPC to the
    /// single-activation registry; the saving is the elided dictionary
    /// payload on the steady-state happy path, not the RPC turn itself.
    /// </para>
    /// </summary>
    private async ValueTask<ReaderStabilityVerdict> ClassifySnap2Async(
        Dictionary<Guid, TxStatus>? snap1,
        long snap1Revision)
    {
        // Both the probe and the disambiguating snapshot must be issued after
        // this reader's fan-out completed; the coalescer's fresh-round rule
        // guarantees that while still sharing the round with concurrent readers.
        var coalescer = RegistryReadCoalescer;
        long revision2;
        try
        {
            revision2 = coalescer is not null
                ? await coalescer.GetRevisionAsync(TreeId)
                : await TxRegistryFanOut.GetDecisionsRevisionAsync(grainFactory, TreeId);
        }
        catch (Exception ex) when (TxRegistryTransportFault.IsTransportFailure(ex))
        {
            return ReaderStabilityVerdict.Unverifiable;
        }
        if (ReaderStabilityGate.IsRevisionStable(snap1Revision, revision2))
        {
            return ReaderStabilityVerdict.Stable;
        }

        // Revision changed during the fan-out. A Committed transition
        // would invalidate snap1; an Aborted-only or pure-Forget
        // transition would not. Issue a fresh atomic
        // SnapshotWithRevisionAsync to disambiguate (using the
        // self-consistent shape avoids re-introducing the snap1
        // skew the optimisation closed), then run the
        // ClassifySnapshot rule.
        Dictionary<Guid, TxStatus>? snap2;
        try
        {
            var snap2Pair = coalescer is not null
                ? await coalescer.GetFreshSnapshotAsync(TreeId)
                : await TxRegistryFanOut.SnapshotWithRevisionAsync(grainFactory, TreeId);
            snap2 = snap2Pair.Decisions;
        }
        catch (Exception ex) when (TxRegistryTransportFault.IsTransportFailure(ex))
        {
            return ReaderStabilityVerdict.Unverifiable;
        }
        return ReaderStabilityGate.ClassifySnapshot(snap1, snap2);
    }
}
