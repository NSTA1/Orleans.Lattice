namespace Orleans.Lattice;

/// <summary>
/// Configuration options for a Lattice tree. Register a named instance to
/// override settings for a specific tree:
/// <code>
/// siloBuilder.Services.Configure&lt;LatticeOptions&gt;("my-tree", o => o.CacheTtl = TimeSpan.FromMilliseconds(100));
/// </code>
/// Global configuration registered with <c>ConfigureLattice(...)</c> uses
/// <c>ConfigureAll</c> and applies to every named tree. A direct configuration of
/// the unnamed options instance applies only when callers resolve that unnamed instance.
/// <para>
/// Structural sizing - the number of keys per leaf, the number of children
/// per internal node, and the shard count - is <em>not</em> configured here.
/// Those values are pinned in the internal tree registry at first-use
/// (seeded from the canonical defaults in
/// <see cref="Orleans.Lattice.BPlusTree.LatticeConstants"/>) and are mutable
/// only through <see cref="ILattice.ResizeAsync"/> (leaf / internal capacity)
/// or <see cref="ILattice.ReshardAsync"/> (shard count). This prevents
/// accidental divergence between the layout a tree was built with and a
/// later configuration change.
/// </para>
/// <para>
/// The virtual shard space is also not configurable here. It is a compile-time
/// constant,
/// <see cref="Orleans.Lattice.BPlusTree.LatticeConstants.DefaultVirtualShardCount"/>
/// (4096), because persisted shard maps reference virtual slots by integer
/// index and changing the constant would invalidate every stored map.
/// </para>
/// </summary>
public class LatticeOptions
{
    /// <summary>Number of keys per page returned by <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetSortedKeysBatchAsync"/>.</summary>
    public int KeysPageSize { get; set; } = DefaultKeysPageSize;

    /// <summary>
    /// Optional bound on the number of entries a cluster-internal
    /// <see cref="ILatticeQueue{T}"/> backed by this tree's options may
    /// hold. When set, enqueueing past the bound evicts the oldest entry
    /// (FIFO eviction) before appending the new one; <see langword="null"/>
    /// (the default) leaves the queue unbounded. When set it must be at
    /// least <c>1</c>, enforced by the options validator. Resolved per
    /// queue via <c>IOptionsMonitor&lt;LatticeOptions&gt;.Get(queueName)</c>.
    /// </summary>
    public int? QueueCapacity { get; set; }

    /// <summary>
    /// Optional upper bound on the number of characters in a key accepted by
    /// the <see cref="ILattice"/> write surface (<see cref="ILattice.SetAsync(string, byte[], CancellationToken)"/>
    /// and its TTL overload, <see cref="ILattice.SetIfVersionAsync"/>,
    /// <see cref="ILattice.GetOrSetAsync"/>, <see cref="ILattice.SetManyAsync"/>,
    /// <see cref="ILattice.SetManyWherePredicateAsync"/>, the single-tree
    /// atomic batch overloads, guarded atomic batches, the cross-tree
    /// <see cref="LatticeCrossTreeAtomicWriteExtensions.SetManyAtomicAsync"/>
    /// extension (every participating tree against its own bound), and the
    /// CRDT delta-apply path). When set, a write whose key is longer
    /// than this bound is rejected with an <see cref="ArgumentException"/>
    /// before any shard work, so a client cannot drive unbounded heap growth
    /// by writing pathologically large keys (memory-exhaustion DoS).
    /// <see langword="null"/> (the default) leaves key length unbounded,
    /// preserving the historical behaviour. When set it must be at least
    /// <c>1</c>, enforced by the options validator.
    /// </summary>
    public int? MaxKeyLength { get; set; }

    /// <summary>
    /// Optional upper bound, in bytes, on the size of a value (or CRDT delta)
    /// accepted by the <see cref="ILattice"/> write surface. When set, a write
    /// whose value exceeds this many bytes is rejected with an
    /// <see cref="ArgumentException"/> before any shard work, so a client
    /// cannot drive unbounded heap growth by writing pathologically large
    /// values (memory-exhaustion DoS). The same checked write surface as
    /// <see cref="MaxKeyLength"/> is covered. <see langword="null"/> (the
    /// default) leaves value size unbounded, preserving the historical
    /// behaviour. When set it must be at least <c>1</c>, enforced by the
    /// options validator.
    /// </summary>
    public int? MaxValueSizeBytes { get; set; }

    /// <summary>
    /// Optional enforcing cap on the number of live (non-tombstone) keys a
    /// single tree may hold. When set and breached, a locally-authored write to
    /// the tree is rejected with a <see cref="LatticeQuotaExceededException"/>
    /// carrying the <c>keys</c> dimension, so a misbehaving multi-tenant
    /// workload cannot grow one tree without bound and starve storage for the
    /// others. <see langword="null"/> (the default) leaves the live-key count
    /// unbounded; enforcement is strictly opt-in and fail-open. When set it must
    /// be at least <c>1</c>, enforced by the options validator.
    /// <para>
    /// The cap is <b>best-effort and approximate</b>. It is evaluated against a
    /// cached, eventually-consistent per-tree aggregate (the same TTL-coalesced
    /// aggregator that backs the storage-usage gauges), never a per-write
    /// fan-out, so concurrent cross-shard writes can overshoot the cap slightly
    /// before the aggregate refreshes, and a freshly-activated tree fails open
    /// until its first sample lands. Replication and atomic-write-saga apply
    /// paths bypass the cap so an incoming replicated write is never rejected.
    /// Delete-only atomic batches, cross-tree atomic batches, bulk loads and
    /// merge applies bypass it as well; single-tree atomic batches that include
    /// an upsert are checked before their saga starts. Resolved per tree via
    /// <c>IOptionsMonitor&lt;LatticeOptions&gt;.Get(treeName)</c>.
    /// </para>
    /// </summary>
    public long? MaxLiveKeys { get; set; } = DefaultMaxLiveKeys;

    /// <summary>
    /// Optional enforcing cap, in bytes, on the estimated storage occupancy a
    /// single tree may occupy (the same figure the
    /// <c>orleans.lattice.storage.total_bytes</c> gauge reports: WAL occupancy plus
    /// snapshot blobs plus leaf/shard-root state). When set and breached, a
    /// locally-authored write is rejected with a
    /// <see cref="LatticeQuotaExceededException"/> carrying the <c>bytes</c>
    /// dimension. <see langword="null"/> (the default) leaves estimated bytes
    /// unbounded; enforcement is strictly opt-in and fail-open. When set it must
    /// be at least <c>1</c>, enforced by the options validator. Shares the
    /// best-effort / approximate, bypass and single-tree atomic-batch
    /// semantics of <see cref="MaxLiveKeys"/>. Resolved per tree via
    /// <c>IOptionsMonitor&lt;LatticeOptions&gt;.Get(treeName)</c>.
    /// </summary>
    public long? MaxEstimatedBytes { get; set; } = DefaultMaxEstimatedBytes;

    /// <summary>
    /// The most batch writes one shard has open at a time before it refuses further
    /// <see cref="ILattice.SetManyAsync"/> batches, guarded ones included. Such a batch
    /// is refused with a <see cref="LatticeSaturatedException"/> whose
    /// <see cref="LatticeSaturatedException.SaturationSource"/> is
    /// <see cref="LatticeSaturationSource.ShardBatchWrites"/>, before anything of it is
    /// logged or kept, so it can be sent again after a short pause. Default
    /// <see cref="DefaultMaxConcurrentBatchWritesPerShard"/>;
    /// <see langword="null"/> disables the limit. When set it must be at least <c>1</c>,
    /// enforced by the options validator.
    /// <para>
    /// Batch writes of a shard run side by side, so while its log is slow, every further
    /// batch is held in memory until its append is confirmed. The limit bounds how many.
    /// It counts batches, not their size. A call that gives up waiting leaves its batch
    /// open on the shard, and its caller can send the next one, so a few callers are
    /// enough to reach the default on a shard that hardly makes progress. Point writes,
    /// typed CRDT batches, bulk loads,
    /// replication, and the copies of a split, merge or resize are neither counted nor
    /// refused. The writes of an atomic batch are counted but never refused, so they can
    /// exceed the limit.
    /// </para>
    /// <para>
    /// Read on every batch write, so a change applies at once. Resolved per tree via
    /// <c>IOptionsMonitor&lt;LatticeOptions&gt;.Get(treeName)</c>.
    /// </para>
    /// </summary>
    public int? MaxConcurrentBatchWritesPerShard { get; set; } = DefaultMaxConcurrentBatchWritesPerShard;

    /// <summary>Default value for <see cref="MaxConcurrentBatchWritesPerShard"/> (4,096).</summary>
    public const int DefaultMaxConcurrentBatchWritesPerShard = 4096;

    /// <summary>
    /// Optional non-enforcing advisory ceiling on the live (non-tombstone) key
    /// count, used to right-size <see cref="MaxLiveKeys"/> before turning
    /// enforcement on. A tree at or above this ceiling is flagged by the
    /// <c>orleans.lattice.admission.over_advisory</c> gauge and every write that
    /// <i>would</i> have been rejected at this ceiling increments the
    /// <c>orleans.lattice.admission.would_reject</c> counter - but no write is
    /// ever rejected. <see langword="null"/> (the default) disables the advisory
    /// signal for the key dimension. When set it must be at least <c>1</c>,
    /// enforced by the options validator.
    /// </summary>
    public long? AdmissionAdvisoryLiveKeys { get; set; } = DefaultAdmissionAdvisoryLiveKeys;

    /// <summary>
    /// Optional non-enforcing advisory ceiling, in bytes, on the estimated
    /// storage occupancy, used to right-size <see cref="MaxEstimatedBytes"/>
    /// before turning enforcement on. Drives the same non-rejecting
    /// <c>orleans.lattice.admission.over_advisory</c> /
    /// <c>orleans.lattice.admission.would_reject</c> dry-run signals as
    /// <see cref="AdmissionAdvisoryLiveKeys"/>, for the byte dimension.
    /// <see langword="null"/> (the default) disables the advisory signal for the
    /// byte dimension. When set it must be at least <c>1</c>, enforced by the
    /// options validator.
    /// </summary>
    public long? AdmissionAdvisoryBytes { get; set; } = DefaultAdmissionAdvisoryBytes;

    /// <summary>
    /// How long a tombstone must exist before it is eligible for compaction.
    /// A grain reminder fires at this interval; tombstones older than this
    /// grace period are permanently removed. Set to <see cref="Timeout.InfiniteTimeSpan"/>
    /// to disable compaction entirely. Per-tree overrides follow the same
    /// named-options pattern as other properties.
    /// </summary>
    public TimeSpan TombstoneGracePeriod { get; set; } = DefaultTombstoneGracePeriod;

    /// <summary>
    /// How long a write refused by a leaf that empty-leaf reclaim has latched
    /// closed keeps retrying before it gives up and surfaces the fault.
    /// <para>
    /// A reclaim fold latches the leaf it is about to remove so that a write
    /// cannot be applied to state that is about to be cleared, and the leaf
    /// refuses mutations for as long as the latch is held. The refusal is
    /// transient by construction - the latch clears when the fold completes
    /// and routing moves on, or when an abandoned fold reopens the leaf - so
    /// the shard root waits it out and retries rather than failing the write.
    /// This bounds that wait.
    /// </para>
    /// <para>
    /// <b>Healthy regime.</b> The latch is held across
    /// <c>TryUnlinkSuccessorAsync</c> and the routing retirement, and the
    /// latter retries its parent call up to three times, so the window's
    /// ceiling is four grain calls: sub-millisecond co-located, single-digit
    /// milliseconds cross-silo, plus whatever scheduling jitter a
    /// garbage-collection pause or a starved thread pool adds. Tens of
    /// milliseconds is a generous reading. The default clears that by about
    /// two orders of magnitude, so jitter alone can never exhaust it.
    /// </para>
    /// <para>
    /// <b>Stuck regime.</b> If those calls are instead hitting the Orleans
    /// response timeout (30s by default), the same arithmetic gives about two
    /// minutes. The default deliberately does <em>not</em> cover that: a fold
    /// blocked for minutes is an outage rather than a transient overlap, and a
    /// write that inherited its wait would exceed any caller's own timeout
    /// while reporting nothing. Failing visibly is the useful behaviour, and
    /// it is what the reclaim interlock exists to produce - it converts a
    /// silent loss of an acknowledged write into a loud one.
    /// </para>
    /// <para>
    /// <b>The guarantee this rests on is conditional.</b> Waiting is only safe
    /// because a retirement latch clears, but the call that reopens an
    /// abandoned fold can itself fail. When it does, the latch is held until
    /// the leaf deactivates - far beyond any sane value here - and the write
    /// fails loudly. That is the correct outcome, but do not read "the latch
    /// is guaranteed to clear" as unconditional.
    /// </para>
    /// <para>
    /// Lower this only to make a test suite fail fast; raising it trades
    /// caller latency under a slow fold for fewer surfaced faults. Per-tree
    /// overrides follow the same named-options pattern as other properties.
    /// </para>
    /// </summary>
    public TimeSpan LeafRetirementRetryDeadline { get; set; } = DefaultLeafRetirementRetryDeadline;

    /// <summary>Default value for <see cref="LeafRetirementRetryDeadline"/> (2 seconds).</summary>
    public static readonly TimeSpan DefaultLeafRetirementRetryDeadline = TimeSpan.FromSeconds(2);

    /// <summary>
    /// Minimum tombstone-to-total ratio (in <c>[0.0, 1.0]</c>) on a single leaf
    /// that triggers an out-of-cycle compaction pass for the leaf's shard,
    /// in addition to the regular reminder-driven cadence governed by
    /// <see cref="TombstoneGracePeriod"/>. The ratio is computed as
    /// <c>tombstones / max(liveKeys + tombstones, 1)</c> after each point or
    /// range delete on the leaf; when it crosses the threshold, the leaf asks its tree's
    /// compaction grain to schedule a pass for the affected shard.
    /// Set to <c>0.0</c> (the default) to disable ratio-based pre-emption -
    /// only the regular reminder fires.
    /// </summary>
    public double MinTombstoneRatioForCompaction { get; set; } = DefaultMinTombstoneRatioForCompaction;

    /// <summary>
    /// Maximum total entry count (live + tombstones) on a single leaf before
    /// the leaf requests an out-of-cycle compaction pass for its shard.
    /// Provides a size-based safety valve that complements
    /// <see cref="MinTombstoneRatioForCompaction"/>: a small leaf at high
    /// ratio is reaped through the ratio trigger, while a large leaf that
    /// has accumulated tombstones (even at low ratio) is reaped through
    /// this trigger. Like the ratio trigger it is evaluated only after a
    /// point or range delete on the leaf. Only fires when the leaf actually contains at least
    /// one tombstone. Set to <c>0</c> (the default) to disable size-based
    /// pre-emption.
    /// </summary>
    public int MaxLeafEntriesBeforeForcedCompaction { get; set; } = DefaultMaxLeafEntriesBeforeForcedCompaction;

    /// <summary>
    /// Maximum live state size, in bytes, that a single leaf may hold before a
    /// split is triggered, measured as the leaf's running
    /// <c>StateBytes</c> total (UTF-8 key length plus stored value length per
    /// entry). Complements the structural
    /// <c>MaxLeafKeys</c> bound: the key count
    /// bounds how many entries a leaf holds, and this bounds how large those
    /// entries are allowed to be in aggregate.
    /// <para>
    /// A key-count bound alone cannot keep a leaf snapshottable. A tree whose
    /// values are large (an approximate-nearest-neighbour index storing a
    /// chunk of vectors per key, say) reaches a multi-hundred-megabyte leaf
    /// while still holding fewer keys than
    /// <c>MaxLeafKeys</c>, so it never splits.
    /// Capturing that leaf's snapshot has to materialise the payload in one
    /// contiguous buffer, which fails with
    /// <see cref="OutOfMemoryException"/> under ambient heap pressure. A failed
    /// capture leaves the leaf without durable snapshot coverage, its
    /// durable-materialiser pin unusable, and - because the tree's WAL trim
    /// floor is a minimum across every pin - the whole tree's WAL untrimmable.
    /// One oversized leaf is therefore enough to stop a tree reclaiming any WAL
    /// at all.
    /// </para>
    /// <para>
    /// Set to <c>0</c> to disable the byte bound and restore pure key-count
    /// splitting. The default is armed rather than disabled because the failure
    /// it prevents is silent, unbounded WAL growth that no operator action
    /// short of a re-index recovers from.
    /// </para>
    /// <para>
    /// The bound is advisory in one direction only: a leaf holding a single
    /// entry larger than the bound is irreducible, because a split pivots on a
    /// median key and cannot divide one entry. Such a leaf is left intact
    /// rather than split into an empty donor forever, and is reported on
    /// <c>leaf_byte_overflow_total</c> with an <c>irreducible</c> outcome.
    /// </para>
    /// </summary>
    public long MaxLeafBytes { get; set; } = DefaultMaxLeafBytes;

    /// <summary>
    /// Whether a point write under concurrent load that leaves a leaf over capacity
    /// (<c>MaxLeafKeys</c> or <see cref="MaxLeafBytes"/>) is acknowledged before the
    /// leaf divides (default <see langword="true"/>; issue #5847). For batch writes
    /// see <see cref="AsyncBatchLeafSplitCompletion"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A division captures the write-ahead log's heads, drains the commits
    /// admitted before them, persists its intent, opens the new sibling's
    /// hand-off marker, transfers the upper half of the rows and closes the
    /// marker - several storage round trips. Run inline, all of them land on the
    /// latency of the one write that happened to tip the leaf over, which is
    /// what lifts write p99 on a growing tree.
    /// </para>
    /// <para>
    /// When <see langword="true"/>, such a write offers the division to its shard
    /// root, which takes it only while it has another write in flight, a batch
    /// write included. The write is acknowledged at once; the shard
    /// root then has the leaf divide and links the new sibling, exactly as it links
    /// a division a write returns. Every serial operation on that shard root except
    /// a by-key read - scans, counts, statistics, conditional writes and every
    /// topology change - waits for a division the shard root is running, as it
    /// waited for a point write that divided inline, so no such operation sees that
    /// division half-done. By-key reads run beside it, and the leaf answers them
    /// correctly (#6958). No operation waits for a batch write that divides inline
    /// (#6951). The wait is bounded
    /// (issue #6942): the shard root lets a waiting serial operation run between
    /// divisions, and holds only a few divisions at a time.
    /// </para>
    /// <para>
    /// A write still divides inline when it is a lone point writer, while a serial
    /// operation or a deactivation is in progress, while the shard root holds as
    /// many divisions as it will, or when it finds its leaf at twice either
    /// capacity bound. Merges and typed CRDT writes always do: the shard root runs
    /// both as serial operations, during which it takes no division.
    /// One division is in flight per leaf at a time; further over-capacity writes
    /// while it is pending return at once, short of that twice-capacity bound. A division that declines to start (commits
    /// admitted before the heads did not drain, or another turn holds the split
    /// gate) or that the shard root loses is re-requested by the leaf after a
    /// short back-off, and a leaf that activates with a division it had not
    /// finished or linked, or over capacity, requests it too, so the division completes
    /// with no further write. A merge of more rows than a leaf holds - an online copy, a
    /// shard split - divides its leaf once, and the shard root divides the halves further
    /// afterwards (#6997). A leaf that is still over capacity a little later requests its next
    /// division itself, also after a large batch write (#7133).
    /// </para>
    /// <para>
    /// Set to <see langword="false"/> to divide inside the triggering write
    /// always, as before, unless the leaf has to read its log first or other writes hold the
    /// division up; it then divides shortly afterwards. A large merge then makes every division its rows need within the
    /// call, which takes longer. A large batch write still divides each leaf once, so its leaves can
    /// stay over capacity until they are written to again. A leaf that cannot schedule a turn of its own (no grain
    /// runtime), or whose shard root predates this option during a rolling
    /// upgrade, always divides inline.
    /// </para>
    /// </remarks>
    public bool AsyncLeafSplitCompletion { get; set; } = DefaultAsyncLeafSplitCompletion;

    /// <summary>Default value for <see cref="AsyncLeafSplitCompletion"/> (<see langword="true"/>).</summary>
    public const bool DefaultAsyncLeafSplitCompletion = true;

    /// <summary>
    /// Whether a batch write that leaves a leaf over capacity is acknowledged before
    /// the leaf divides too (default <see langword="false"/>; issue #6942). Has no
    /// effect while <see cref="AsyncLeafSplitCompletion"/> is <see langword="false"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// When <see langword="false"/>, a batch write divides its leaf before it returns.
    /// No operation waits for that division.
    /// </para>
    /// <para>
    /// When <see langword="true"/>, the batch write offers the division to its shard
    /// root as <see cref="AsyncLeafSplitCompletion"/> describes, and a lone batch
    /// writer's is taken too. Batch writes are faster, and every serial operation on
    /// the shard root except a by-key read then waits for the division, within the
    /// bounds described there. Calls queued behind such an operation wait with it,
    /// by-key reads included, so on a shard kept busy by batch inserts reads, point
    /// writes and atomic writes slow down. Turn it on for a tree whose load is mostly
    /// batch inserts and whose other callers tolerate that.
    /// </para>
    /// </remarks>
    public bool AsyncBatchLeafSplitCompletion { get; set; } = DefaultAsyncBatchLeafSplitCompletion;

    /// <summary>Default value for <see cref="AsyncBatchLeafSplitCompletion"/> (<see langword="false"/>).</summary>
    public const bool DefaultAsyncBatchLeafSplitCompletion = false;

    /// <summary>
    /// How long a tree's range-delete window outlives the last range delete that used it
    /// (issue #6941). Set to <see cref="TimeSpan.Zero"/> to open no window. The value is
    /// checked about once a minute.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Before a range delete appends anything, every shard of the tree must hold the leaves
    /// it can reach on the replay-based checkpoint advance. Without a window, each delete
    /// writes a marker on every shard and closes it again: two writes per shard per delete.
    /// With one, the first delete of a burst writes one marker per shard over the whole key
    /// range, and each delete then records its own range in the tree's range-delete fence
    /// row only. A shard root reads that row for a leaf that asks to advance, and holds the
    /// leaves an open delete overlaps, as before. When the window ends, each shard takes the
    /// window's closes in one write.
    /// </para>
    /// <para>
    /// A longer window spares more marker writes to deletes that are further apart. While
    /// one is open, each checkpoint tick of an active leaf may cost its shard root one more
    /// storage read, and a shard root on a build that predates the window holds every leaf
    /// on the replay-based advance, which is slower and never unsafe.
    /// </para>
    /// </remarks>
    public TimeSpan RangeDeleteWindowIdleTimeout { get; set; } = DefaultRangeDeleteWindowIdleTimeout;

    /// <summary>Default value for <see cref="RangeDeleteWindowIdleTimeout"/> (5 minutes).</summary>
    public static readonly TimeSpan DefaultRangeDeleteWindowIdleTimeout = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Minimum interval between consecutive out-of-cycle compaction passes
    /// for the same <c>(treeId, shardIndex)</c> when triggered by
    /// <see cref="MinTombstoneRatioForCompaction"/> or
    /// <see cref="MaxLeafEntriesBeforeForcedCompaction"/>. Prevents a hot
    /// leaf from monopolising the compactor's grain timer with rapid-fire
    /// requests. The cooldown is independent of the regular reminder
    /// cadence: a regular reminder pass always proceeds regardless of any
    /// per-shard cooldown record. Operator-initiated requests via
    /// <c>RequestCompactionAsync</c> bypass the cooldown.
    /// </summary>
    public TimeSpan CompactionTriggerCooldown { get; set; } = DefaultCompactionTriggerCooldown;

    /// <summary>
    /// Per-shard tick interval used by <c>TombstoneCompactionGrain</c>'s
    /// internal grain timer when walking a compaction pass. Each tick processes
    /// at most one leaf batch from one shard, then waits this long before the
    /// next tick so the grain returns control to the Orleans scheduler between
    /// batches (avoiding a long-running grain call that could hit Orleans timeouts
    /// and starve concurrent <c>RequestCompactionAsync</c> callers). The
    /// interval is a **scheduler-fairness knob, not a grain-deactivation
    /// knob** - leaf activation lifetime is governed by the silo's
    /// <c>GrainCollectionOptions.CollectionAge</c> and is independent of
    /// this value. Lower values speed up full passes (a 1024-shard tree
    /// at 2 s = ~34 min/pass; same tree at 200 ms = ~3.4 min/pass) at
    /// the cost of less scheduler headroom for other grains. Values
    /// below <see cref="MinCompactionShardTickInterval"/> are clamped to
    /// the floor with a one-shot warning per tree per process.
    /// The value is the compaction pass's grain-timer period, so options
    /// validation rejects one above <c>0xFFFFFFFE</c> milliseconds (about
    /// 49.7 days), the longest period a grain timer accepts.
    /// Snapshotted at pass start, so mid-pass option changes do not
    /// retroactively reshape an in-flight pass.
    /// </summary>
    public TimeSpan CompactionShardTickInterval { get; set; } = DefaultCompactionShardTickInterval;

    /// <summary>
    /// Maximum number of leaves the tombstone-compaction coordinator visits
    /// within a single physical shard before yielding for one
    /// <see cref="CompactionShardTickInterval"/>. The leaf walk resumes on
    /// the next timer tick from a persisted in-shard cursor, so progress
    /// survives silo crashes the same way the shard cursor does.
    /// <para>
    /// This is the dominant control on **peak concurrent leaf activations**
    /// during a pass. Each timer tick walks at most one batch of this many
    /// leaves from one shard, so the tick gap applies between batches within a
    /// shard as well as between shards. Without batching, a full pass
    /// activates every leaf in the tree at least once, and a pass that
    /// completes inside one <c>GrainCollectionOptions.CollectionAge</c>
    /// window has effectively activated the entire leaf set at once.
    /// Batching caps peak activations to roughly
    /// <c>CompactionLeafBatchSize * (CollectionAge / CompactionShardTickInterval)</c>
    /// regardless of tree size.
    /// </para>
    /// <para>
    /// Default 64 reproduces pre-batching behaviour exactly on shards
    /// with &lt;= 64 leaves (the common case). Values below
    /// <see cref="MinCompactionLeafBatchSize"/> are clamped to the floor
    /// with a one-shot warning per tree per process. Snapshotted at pass
    /// start, so mid-pass option changes do not retroactively reshape an
    /// in-flight pass.
    /// </para>
    /// <para>
    /// <b>This also sizes the empty-leaf reclaim walk, which is not obvious
    /// from the name.</b> The compactor passes this value to
    /// <c>ReclaimEmptyLeavesAsync</c> as its fold budget, and that pass probes
    /// up to sixteen leaves for every leaf it may fold - so a pass is eligible
    /// to walk up to <c>CompactionLeafBatchSize * 16</c> leaves sequentially,
    /// 1024 at this default, while holding the shard root's non-reentrant
    /// turn. Raising this to 625 or beyond saturates the reclaim walk's own
    /// 10,000-leaf clamp. Treat a large value here as a change to two
    /// subsystems, not one.
    /// </para>
    /// <para>
    /// That walk is bounded a second time by
    /// <see cref="BackgroundDrainMaxDuration"/>, whichever binds first, so a
    /// raised value here can no longer run a pass past the caller's Orleans
    /// response timeout (issue 2131). The reason the wall clock is the bound
    /// that keeps that promise, and this knob is not, is that the cost of a
    /// probe is not a constant: warm and co-located it is sub-millisecond,
    /// cold against remote storage it is a state read. No probe count is
    /// therefore correct for both deployments, whereas a deadline is
    /// denominated in the same quantity as the timeout it has to stay inside.
    /// A pass that runs out of time stops on the leaf it is standing on and
    /// records it, so the next pass resumes rather than restarting; raising
    /// this knob buys a longer pass where a pass is cheap enough to finish,
    /// and yields a resumable partial pass where it is not.
    /// </para>
    /// </summary>
    public int CompactionLeafBatchSize { get; set; } = DefaultCompactionLeafBatchSize;

    /// <summary>
    /// How soon (in milliseconds) a shard root persists its dirty-leaf marks after the
    /// first delete that follows a quiet spell.
    /// Every routed <c>Delete</c> stamps the destination leaf into an
    /// in-memory pending-marks map; a grain timer on the shard root ticks at this
    /// interval and persists the pending marks with one <c>WriteStateAsync</c>,
    /// regardless of how many distinct leaves were dirtied. While deletes keep
    /// arriving, <see cref="DirtyLeafStreamFlushIntervalMs"/> spaces those writes out. Snapshot reads from
    /// the compaction coordinator (<c>GetDirtyLeavesSinceLastCompactionAsync</c>)
    /// read the in-memory marks directly rather than flushing them first; drain
    /// calls (<c>ClearDirtyLeavesUpToAsync</c>) and clean deactivation flush pending
    /// marks, so persistence is best-effort-coalesced rather than best-effort-lost.
    /// <para>
    /// Default <c>50 ms</c> trades at most one flush-interval of dirty
    /// signal against eliminating the per-Delete storage write from the
    /// shard-root hot path. Set to <c>0</c> to disable timer coalescing: every
    /// first-call-per-leaf-per-window starts a best-effort flush immediately,
    /// without awaiting it on the write path, and
    /// <see cref="DirtyLeafStreamFlushIntervalMs"/> has no effect.
    /// </para>
    /// </summary>
    public int DirtyLeafFlushIntervalMs { get; set; } = DefaultDirtyLeafFlushIntervalMs;

    /// <summary>
    /// The least time (in milliseconds) between two writes of a shard root's dirty-leaf
    /// marks while deletes keep arriving. The first delete after a quiet spell of this length
    /// is still persisted within <see cref="DirtyLeafFlushIntervalMs"/>.
    /// <para>
    /// Only an unclean stop loses a mark, and what it costs is space, never data: the leaf
    /// keeps its tombstones until a compaction pass finds the shard's dirty set empty and
    /// walks every leaf, or until the leaf is deleted from again. A larger value writes the
    /// shard root less often during a stream of deletes and lets such a stop lose more marks.
    /// Default <c>5000 ms</c>. Set to <c>0</c> or less to write once per
    /// <see cref="DirtyLeafFlushIntervalMs"/> instead.
    /// </para>
    /// </summary>
    public int DirtyLeafStreamFlushIntervalMs { get; set; } = DefaultDirtyLeafStreamFlushIntervalMs;

    /// <summary>
    /// Number of leaf caches each shard root pre-warms when
    /// <see cref="ILattice.WarmUpAsync"/> runs, ranked by a persisted histogram
    /// of the leaves this shard's reads have visited.
    /// Defaults to <see cref="DefaultLeafCachePreWarmCount"/> (<c>8</c>).
    /// <c>0</c> is the kill switch: it disables the whole feature, so no access
    /// is tracked, nothing is persisted, and warm-up primes nothing - exactly the
    /// behaviour of a deployment from before the feature existed.
    /// <para>
    /// When positive, every routed cache read increments the target leaf's visit
    /// count in a bounded in-memory histogram. A coalescing timer
    /// (<see cref="LeafAccessModelFlushIntervalMs"/>) persists a compact
    /// snapshot of the histogram into the shard root's own state, and a clean
    /// deactivation flushes it once more, so the ranking survives a silo
    /// restart. On the next warm-up the shard root ranks its leaves by observed
    /// read frequency - what fraction of reads land on each leaf, rather than
    /// mere recency - and primes that many
    /// <c>LeafCacheGrain</c> activations with a bounded, best-effort fan-out.
    /// Because the shard root is the only caller of the stateless-worker leaf
    /// cache, the primed activations land on the silo that will serve the
    /// subsequent reads.
    /// </para>
    /// <para>
    /// Capped at <see cref="MaxLeafCachePreWarmCount"/>. A failure to prime any
    /// individual leaf is swallowed - pre-warm can never fail warm-up.
    /// </para>
    /// </summary>
    public int LeafCachePreWarmCount { get; set; } = DefaultLeafCachePreWarmCount;

    /// <summary>
    /// Coalescing window (in milliseconds) for persisting the shard root's
    /// leaf-access histogram. A grain timer drains the model at most once
    /// per interval and only when it has changed materially - the set of
    /// leaves a pre-warm would prime moved, or the observation total at least
    /// doubled since the durable snapshot - so read traffic never pays a
    /// storage write and an idle shard root never rewrites its state row.
    /// Clean deactivation always performs a final flush of any change.
    /// <para>
    /// Set to <c>0</c> to persist only on deactivation, which is free under
    /// read load but loses the model entirely on an ungraceful silo kill.
    /// Ignored when <see cref="LeafCachePreWarmCount"/> is <c>0</c>.
    /// </para>
    /// </summary>
    public int LeafAccessModelFlushIntervalMs { get; set; } = DefaultLeafAccessModelFlushIntervalMs;

    /// <summary>
    /// How long a soft-deleted tree is retained before its grains are permanently
    /// purged. During this window the shards stored under the tree's id are marked
    /// deleted (reads and writes on them throw
    /// <see cref="InvalidOperationException"/>), but their data still exists in
    /// storage and can be recovered with <see cref="ILattice.RecoverTreeAsync"/>.
    /// A delete acts on the logical tree: when a resize, shadow-cutover restore
    /// or schema remediation has aliased it to a physical copy, the delete marks
    /// the live copy the alias targets (see <see cref="ILattice.DeleteTreeAsync"/>).
    /// A resize uses the same window for the tree's old physical copy, but that
    /// retirement is silent and <see cref="ILattice.UndoResizeAsync"/> can
    /// reverse it until the copy is purged. After the duration elapses, a grain
    /// reminder triggers a full purge that
    /// walks every shard and clears all leaf and internal node state.
    /// Set to <see cref="TimeSpan.Zero"/> to purge on the first reminder tick, one
    /// minute after the delete, because the reminder period is clamped to at least
    /// one minute.
    /// <para>
    /// The window is not a bound on how long a routing activation may cache a
    /// physical copy, and correctness does not depend on its length: the purge
    /// leaves a tombstone on every shard, so a router that still caches a purged
    /// copy - a resized tree's old copy, for instance - is refused with the same
    /// stale-routing signal the window gives and retries on the live copy, rather
    /// than reading an empty tree or losing a write (issue #4503).
    /// </para>
    /// </summary>
    public TimeSpan SoftDeleteDuration { get; set; } = DefaultSoftDeleteDuration;

    /// <summary>
    /// Minimum time between consecutive delta refreshes from the primary leaf
    /// in the <c>LeafCacheGrain</c>. When set to <see cref="TimeSpan.Zero"/>
    /// (the default), every read triggers a delta refresh - the version-vector
    /// comparison on the primary is cheap but the RPC overhead remains. Setting
    /// a non-zero value (e.g. 100 ms) allows the cache to serve reads from its
    /// local dictionary without contacting the primary, trading freshness for
    /// lower read latency. When the primary leaf is on the same silo and its
    /// revision cookie has not advanced, the cache can skip the cross-grain delta
    /// call even before this TTL elapses. This option can be changed freely at any time.
    /// </summary>
    public TimeSpan CacheTtl { get; set; } = DefaultCacheTtl;

    /// <summary>
    /// Optional upper bound, in bytes, on the resident value-payload memory a
    /// single <c>LeafCacheGrain</c> activation may hold in its read-through
    /// mirror. <c>null</c> (the default) leaves the mirror unbounded - it
    /// grows to a faithful 1:1 copy of the primary leaf's live entry set,
    /// which is the lowest-latency configuration but scales per-silo memory
    /// linearly with the touched-leaf entry count.
    /// <para>
    /// When set to a positive value, the cache evicts <em>value payloads
    /// only</em> (never whole rows) in least-recently-used order once the sum
    /// of resident <c>byte[]</c> payload lengths would exceed the budget. The
    /// per-row metadata envelope (timestamp, delivery-sequence position,
    /// tombstone / migration flags) is always retained, so eviction cannot
    /// violate the delta-refresh cursor, pending-key, moved-away, or
    /// migrated-entry contracts. A read that lands on an evicted payload
    /// transparently delegates to the primary leaf (one RPC) and is counted as
    /// a cache miss; hot keys stay resident and continue to serve from memory.
    /// Only the value payload is bounded - the retained envelope metadata
    /// (tens of bytes per row) is not counted against this budget.
    /// </para>
    /// <para>
    /// Intended as deploy-time configuration; the budget is re-read on each
    /// cache refresh so a running silo honours option changes, but toggling it
    /// on a warm activation only bounds payloads merged after the change.
    /// </para>
    /// </summary>
    public long? MaxCacheValueBytes { get; set; } = DefaultMaxCacheValueBytes;

    /// <summary>Default value for <see cref="SoftDeleteDuration"/> (72 hours).</summary>
    public static readonly TimeSpan DefaultSoftDeleteDuration = TimeSpan.FromHours(72);

    /// <summary>Default value for <see cref="TombstoneGracePeriod"/> (24 hours).</summary>
    public static readonly TimeSpan DefaultTombstoneGracePeriod = TimeSpan.FromHours(24);

    /// <summary>Default value for <see cref="MinTombstoneRatioForCompaction"/> (<c>0.0</c> - disabled).</summary>
    public const double DefaultMinTombstoneRatioForCompaction = 0.0;

    /// <summary>
    /// Default value for <see cref="MaxLeafEntriesBeforeForcedCompaction"/>
    /// (<c>0</c> - disabled).
    /// <para>
    /// Deliberately left disabled. Arming a size trigger cluster-wide has two
    /// costs that a host is better placed than the library to accept. First,
    /// <c>TombstoneCompactionGrain</c> only opens the compaction
    /// <c>trigger</c> metric-tag scope when this knob or
    /// <see cref="MinTombstoneRatioForCompaction"/> is non-default, so turning
    /// it on by default would start tagging previously untagged per-leaf
    /// instruments and silently break every dashboard filtering on the empty
    /// trigger label. Second, after delete and range-delete commits the leaf evaluates
    /// the trigger by walking its whole entry table, which forces a
    /// partially hydrated leaf to materialise in full and works against
    /// <see cref="LeafPartialHydrationEnabled"/>. Nothing is lost by leaving it
    /// off: the reminder-driven compaction pass still reaps tombstones on its
    /// regular cadence, and a host that knows its trees churn can arm the
    /// trigger per tree (as the repository-context host does for its churn
    /// trees).
    /// </para>
    /// </summary>
    public const int DefaultMaxLeafEntriesBeforeForcedCompaction = 0;

    /// <summary>
    /// Default value for <see cref="MaxLeafBytes"/> (64 MiB).
    /// <para>
    /// Armed by default, unlike the other leaf-size valve
    /// <see cref="DefaultMaxLeafEntriesBeforeForcedCompaction"/>, because the
    /// two guard opposite kinds of failure. Leaving ratio-based compaction off
    /// costs only some deferred tombstone reclamation, which the reminder-driven
    /// pass performs anyway. Leaving the byte bound off costs a tree that can
    /// never trim its WAL again, because one uncapturable leaf zeroes the
    /// tree-wide trim floor, and the tree does not recover on its own.
    /// </para>
    /// <para>
    /// The value is chosen so that a capture stays far inside a modest process
    /// heap rather than merely inside the largest single array the runtime
    /// permits. Capturing a leaf materialises its payload several times over
    /// concurrently: the exact-sized encoded frame, the deep copy taken when
    /// the blob crosses the grain call boundary, and the serializer's growth
    /// buffer, which doubles from a small initial capacity and so holds both
    /// the old and new arrays at each step. A 64 MiB leaf therefore costs on
    /// the order of a few hundred megabytes transiently, which a default
    /// container tolerates, while leaving ordinary trees (whose leaves are
    /// kilobytes) entirely unaffected: they never approach the bound and so
    /// never split on it.
    /// </para>
    /// </summary>
    public const long DefaultMaxLeafBytes = 64L * 1024 * 1024;

    /// <summary>Default value for <see cref="CompactionTriggerCooldown"/> (5 minutes).</summary>
    public static readonly TimeSpan DefaultCompactionTriggerCooldown = TimeSpan.FromMinutes(5);

    /// <summary>Default value for <see cref="CompactionShardTickInterval"/> (500 milliseconds).</summary>
    public static readonly TimeSpan DefaultCompactionShardTickInterval = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Minimum effective value for <see cref="CompactionShardTickInterval"/>
    /// (100 milliseconds). Configured values below this floor are clamped
    /// up by <see cref="Orleans.Lattice.BPlusTree.LatticeOptionsResolver"/> with a one-shot warning
    /// per tree per process. The floor exists so a pathological setting
    /// (e.g. 1 ms) cannot starve the rest of the compactor grain's
    /// scheduler quota by yielding too briefly between shard walks.
    /// </summary>
    public static readonly TimeSpan MinCompactionShardTickInterval = TimeSpan.FromMilliseconds(100);

    /// <summary>Default value for <see cref="CompactionLeafBatchSize"/> (64 leaves).</summary>
    public const int DefaultCompactionLeafBatchSize = 64;

    /// <summary>
    /// Default value for <see cref="DirtyLeafFlushIntervalMs"/> (50 ms).
    /// Coalesces shard-root dirty-leaf marks into one <c>WriteStateAsync</c>
    /// per window, removing the per-Delete storage write from the hot path.
    /// </summary>
    public const int DefaultDirtyLeafFlushIntervalMs = 50;

    /// <summary>Default value for <see cref="DirtyLeafStreamFlushIntervalMs"/> (5 s).</summary>
    public const int DefaultDirtyLeafStreamFlushIntervalMs = 5_000;

    /// <summary>
    /// Default value for <see cref="LeafCachePreWarmCount"/> (<c>8</c>).
    /// <para>
    /// Leaf-cache pre-warm is <b>on by default</b>: a cold-start improvement that
    /// has to be switched on heals nothing, because the deployments that most need
    /// it are precisely the ones nobody reconfigures. The value matches the shard
    /// root's own pre-warm fan-out concurrency, so warm-up issues exactly one
    /// bounded wave of priming calls per shard and never queues behind its own
    /// semaphore - the warm-up cost is one round trip regardless of shard count.
    /// It is one eighth of <see cref="MaxLeafCachePreWarmCount"/>, leaving ample
    /// headroom for a deployment with a wider hot set.
    /// </para>
    /// <para>
    /// Set <see cref="LeafCachePreWarmCount"/> to <c>0</c> to restore the previous
    /// behaviour exactly: no access tracking, no persisted model, and a warm-up
    /// that primes nothing.
    /// </para>
    /// </summary>
    public const int DefaultLeafCachePreWarmCount = 8;

    /// <summary>
    /// Hard upper bound on <see cref="LeafCachePreWarmCount"/> (<c>64</c>).
    /// Matches the number of leaves the shard root persists, so a larger
    /// request could never be satisfied from the durable model anyway.
    /// </summary>
    public const int MaxLeafCachePreWarmCount = 64;

    /// <summary>
    /// Default value for <see cref="LeafAccessModelFlushIntervalMs"/>
    /// (<c>30000 ms</c>). One small shard-root state write per 30 seconds of
    /// read activity is negligible next to the read traffic that produced it,
    /// and bounds the model loss from an ungraceful silo kill to one window.
    /// </summary>
    public const int DefaultLeafAccessModelFlushIntervalMs = 30_000;

    /// <summary>
    /// Minimum effective value for <see cref="CompactionLeafBatchSize"/>
    /// (<c>1</c> leaf). Configured values below this floor are clamped up
    /// by <see cref="Orleans.Lattice.BPlusTree.LatticeOptionsResolver"/> with a one-shot warning per
    /// tree per process. A batch size of zero would stall the pass
    /// indefinitely; a batch size of one is the legitimate "yield after
    /// every leaf" extreme.
    /// </summary>
    public const int MinCompactionLeafBatchSize = 1;

    /// <summary>Default value for <see cref="KeysPageSize"/>.</summary>
    public const int DefaultKeysPageSize = 512;

    /// <summary>Default value for <see cref="CacheTtl"/> (zero - refresh on every read).</summary>
    public static readonly TimeSpan DefaultCacheTtl = TimeSpan.Zero;

    /// <summary>Default value for <see cref="MaxCacheValueBytes"/> (<c>null</c> - the read-through cache mirror is unbounded).</summary>
    public static readonly long? DefaultMaxCacheValueBytes = null;

    /// <summary>Default value for <see cref="MaxLiveKeys"/> (<c>null</c> - live-key admission control disabled).</summary>
    public static readonly long? DefaultMaxLiveKeys = null;

    /// <summary>Default value for <see cref="MaxEstimatedBytes"/> (<c>null</c> - byte admission control disabled).</summary>
    public static readonly long? DefaultMaxEstimatedBytes = null;

    /// <summary>Default value for <see cref="AdmissionAdvisoryLiveKeys"/> (<c>null</c> - the live-key advisory dry-run signal is disabled).</summary>
    public static readonly long? DefaultAdmissionAdvisoryLiveKeys = null;

    /// <summary>Default value for <see cref="AdmissionAdvisoryBytes"/> (<c>null</c> - the byte advisory dry-run signal is disabled).</summary>
    public static readonly long? DefaultAdmissionAdvisoryBytes = null;

    /// <summary>
    /// When <c>true</c>, <see cref="ILattice.KeysAsync"/> pre-fetches the next page
    /// from each shard in parallel while the current page is being consumed,
    /// hiding per-shard grain-call latency during ordered scans. Because pre-fetched
    /// pages are held in memory until consumed, callers that abort iteration early
    /// (e.g. <c>Take(n)</c>) pay for pages they never read. Disabled by default.
    /// This option can also be overridden per-call via the <c>prefetch</c> parameter
    /// on <see cref="ILattice.KeysAsync"/>.
    /// </summary>
    public bool PrefetchKeysScan { get; set; } = DefaultPrefetchKeysScan;

    /// <summary>Default value for <see cref="PrefetchKeysScan"/> (<c>false</c>).</summary>
    public const bool DefaultPrefetchKeysScan = false;

    /// <summary>
    /// When <c>true</c>, <see cref="ILattice.EntriesAsync"/> pre-fetches the next page
    /// from each shard in parallel while the current page is being consumed,
    /// hiding per-shard grain-call latency during ordered entry scans. Because
    /// entries carry <c>byte[]</c> values, pre-fetched pages increase in-flight memory
    /// proportionally to <c>shardCount × KeysPageSize × avgValueSize</c>, so this is
    /// gated separately from <see cref="PrefetchKeysScan"/>. Callers that abort
    /// iteration early (e.g. <c>Take(n)</c>) pay for pages they never read.
    /// Disabled by default. This option can also be overridden per-call via the
    /// <c>prefetch</c> parameter on <see cref="ILattice.EntriesAsync"/>.
    /// </summary>
    public bool PrefetchEntriesScan { get; set; } = DefaultPrefetchEntriesScan;

    /// <summary>Default value for <see cref="PrefetchEntriesScan"/> (<c>false</c>).</summary>
    public const bool DefaultPrefetchEntriesScan = false;

    /// <summary>
    /// When <c>true</c> (the default), single-key point reads
    /// (<see cref="ILattice.GetAsync"/>) are first attempted on an interleavable,
    /// optimistic shard-root path, so concurrent reads against one shard overlap
    /// their leaf round trips instead of queueing one per round trip. The read is
    /// validated against an in-memory routing epoch that every potentially
    /// routing-mutating shard-root call bumps; a read that overlapped such a call (a
    /// root promotion, a split or move-away publish, a bulk load, a state reload) is
    /// discarded and repeated on the serial path, so the result is never less
    /// consistent than the serial read. The optimistic read goes to the primary leaf
    /// (bypassing the leaf cache). Uncontended present reads use the raw byte reply;
    /// a point-write admission epoch detects overlap across the leaf await.
    /// Overlapping point writes and missing keys require the leaf's activation epoch
    /// and routing generation. A missing key validates only when the leaf proves
    /// ownership of its range in the same synchronous turn as the observation.
    /// Non-splitting point Sets preserve those proofs; topology changes invalidate
    /// them. Old leaves without ownership metadata fall back to serial reads
    /// whenever this proof is required.
    /// Set to <c>false</c> to send every point read straight to the serial path.
    /// </summary>
    public bool OptimisticShardRootPointReads { get; set; } = DefaultOptimisticShardRootPointReads;

    /// <summary>Default value for <see cref="OptimisticShardRootPointReads"/> (<c>true</c>).</summary>
    public const bool DefaultOptimisticShardRootPointReads = true;

    /// <summary>
    /// When <c>true</c>, the autonomic <c>HotShardMonitorGrain</c> periodically
    /// polls each physical shard's hotness counters (<see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetSamplingStatusAsync"/>)
    /// and triggers an online adaptive split when the observed
    /// operations-per-second exceeds <see cref="HotShardOpsPerSecondThreshold"/>.
    /// Splits happen fully online via shadow-writing - no shard is ever taken
    /// offline. Set to <c>false</c> to disable autonomic splitting entirely.
    /// </summary>
    public bool AutoSplitEnabled { get; set; } = DefaultAutoSplitEnabled;

    /// <summary>Default value for <see cref="AutoSplitEnabled"/> (<c>true</c>).</summary>
    public const bool DefaultAutoSplitEnabled = true;

    /// <summary>
    /// Operations-per-second threshold above which a shard is considered hot
    /// and eligible for an autonomic split. Computed as
    /// <c>(reads + writes) / window.TotalSeconds</c> over the period reported
    /// by <see cref="Orleans.Lattice.BPlusTree.ShardHotness.Window"/>. Lower values trigger splits more
    /// aggressively; the default of 200 ops/s is intentionally low so splits
    /// occur well before throughput degrades.
    /// </summary>
    public int HotShardOpsPerSecondThreshold { get; set; } = DefaultHotShardOpsPerSecondThreshold;

    /// <summary>Default value for <see cref="HotShardOpsPerSecondThreshold"/> (200).</summary>
    public const int DefaultHotShardOpsPerSecondThreshold = 200;

    /// <summary>
    /// How often the autonomic monitor polls shard hotness counters.
    /// Shorter intervals detect hot shards faster at a small CPU cost.
    /// The interval is the monitor's grain-timer period, so it must be at most
    /// about 49.7 days (<c>0xFFFFFFFE</c> milliseconds); the validator rejects a
    /// longer value, which a grain timer would refuse to arm.
    /// </summary>
    public TimeSpan HotShardSampleInterval { get; set; } = DefaultHotShardSampleInterval;

    /// <summary>Default value for <see cref="HotShardSampleInterval"/> (30 seconds).</summary>
    public static readonly TimeSpan DefaultHotShardSampleInterval = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Minimum interval between consecutive autonomic splits of the same
    /// physical shard. Prevents thrashing when a single hot virtual slot
    /// dominates traffic (the slot will be split once, then need to wait this
    /// long before the new shard can be split again).
    /// </summary>
    public TimeSpan HotShardSplitCooldown { get; set; } = DefaultHotShardSplitCooldown;

    /// <summary>Default value for <see cref="HotShardSplitCooldown"/> (2 minutes).</summary>
    public static readonly TimeSpan DefaultHotShardSplitCooldown = TimeSpan.FromMinutes(2);

    /// <summary>
    /// How disproportionately loaded the hottest shard must be, relative to the
    /// tree's own median shard load, before any autonomic split is admitted.
    /// <para>
    /// <see cref="HotShardOpsPerSecondThreshold"/> measures how <em>fast</em> a
    /// shard is; this measures the <em>shape</em> of the load. A bulk ingest
    /// streams writes uniformly across the whole key space, so every shard sits
    /// far above the rate threshold while none is disproportionately loaded:
    /// splitting cannot relieve it (each half is equally hot) and the only
    /// durable effect is a permanent multiplication of grain activations. The
    /// monitor therefore computes <c>maxShardRate / medianShardRate</c> across
    /// the tree's physical shards each pass and admits splits only when that
    /// ratio reaches this value. A uniformly loaded tree sits at approximately
    /// <c>1.0</c> and is never a split candidate; a genuinely skewed read
    /// workload sits well above it and still splits exactly as before.
    /// </para>
    /// <para>
    /// The median (rather than the mean) is used because it is robust: one hot
    /// shard among many barely moves it, so the ratio reflects true
    /// concentration rather than being diluted by the shard count.
    /// </para>
    /// <para>
    /// Must be strictly greater than
    /// <see cref="HotShardConsolidationSkewRatio"/>: the gap between the two is
    /// the hysteresis dead band in which neither the split trigger nor the
    /// consolidation trigger fires, which is what stops the two control loops
    /// oscillating against each other. A value at or below <c>1.0</c> disables
    /// the skew gate entirely and restores pure rate-based admission.
    /// </para>
    /// </summary>
    public double HotShardMinSkewRatio { get; set; } = DefaultHotShardMinSkewRatio;

    /// <summary>Default value for <see cref="HotShardMinSkewRatio"/> (1.5).</summary>
    public const double DefaultHotShardMinSkewRatio = 1.5;

    /// <summary>
    /// The load-skew ratio at or below which a tree counts as uniformly loaded,
    /// and is therefore a candidate for shard <em>consolidation</em> rather than
    /// splitting. Measured on exactly the same statistic as
    /// <see cref="HotShardMinSkewRatio"/> (<c>maxShardRate / medianShardRate</c>).
    /// <para>
    /// The split trigger fires at or above <see cref="HotShardMinSkewRatio"/>;
    /// the consolidation trigger fires at or below this value. The interval
    /// between them is a dead band in which neither acts, so a tree that has
    /// just been split cannot immediately qualify for consolidation and a tree
    /// that has just been consolidated cannot immediately qualify for a split.
    /// This value must therefore be strictly less than
    /// <see cref="HotShardMinSkewRatio"/>.
    /// </para>
    /// </summary>
    public double HotShardConsolidationSkewRatio { get; set; } = DefaultHotShardConsolidationSkewRatio;

    /// <summary>Default value for <see cref="HotShardConsolidationSkewRatio"/> (1.15).</summary>
    public const double DefaultHotShardConsolidationSkewRatio = 1.15;

    /// <summary>
    /// Minimum number of live entries a physical shard must hold before it is
    /// eligible for an autonomic split, whatever its operation rate.
    /// <para>
    /// A split relieves a hot shard by moving half of its virtual slots to a
    /// newly allocated physical shard. That can only help when there is enough
    /// data to redistribute: splitting a shard holding a few dozen records
    /// relieves nothing and permanently doubles the tree's activation
    /// footprint. This floor makes an under-occupied shard structurally
    /// ineligible so a pathological hotness signal cannot shatter a small tree.
    /// </para>
    /// <para>
    /// Occupancy is sampled with a single
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.CountAsync()"/> per
    /// candidate, and only for shards that already cleared every cheaper gate,
    /// so a tree under uniform load pays nothing for it. Set to <c>0</c> to
    /// disable the occupancy floor (and its probe) entirely.
    /// </para>
    /// </summary>
    public int HotShardMinShardEntries { get; set; } = DefaultHotShardMinShardEntries;

    /// <summary>Default value for <see cref="HotShardMinShardEntries"/> (1024).</summary>
    public const int DefaultHotShardMinShardEntries = 1024;

    /// <summary>
    /// Absolute ceiling on the number of physical shards a tree may reach
    /// through autonomic splitting. Once the tree's physical shard count
    /// reaches this value the monitor admits no further splits, whatever the
    /// observed load, so a pathological or mis-calibrated hotness signal cannot
    /// run a tree away into thousands of shards.
    /// <para>
    /// The ceiling bounds <em>autonomic</em> growth only: an explicit
    /// <see cref="ILattice.ReshardAsync"/> is an operator decision and is not
    /// gated by it. A tree deliberately configured with more physical shards
    /// than this ceiling simply never splits autonomically; raise the ceiling
    /// to re-enable growth for such a tree. Set to <c>0</c> (or less) for no
    /// ceiling.
    /// </para>
    /// </summary>
    public int MaxPhysicalShardsPerTree { get; set; } = DefaultMaxPhysicalShardsPerTree;

    /// <summary>Default value for <see cref="MaxPhysicalShardsPerTree"/> (256).</summary>
    public const int DefaultMaxPhysicalShardsPerTree = 256;

    /// <summary>
    /// Maximum number of autonomic splits that can be in flight concurrently
    /// for a single tree. The monitor refuses to start a new split while this
    /// many are already active. Defaults to 2 - splits are I/O-bounded by the
    /// drain phase but small enough that two parallel splits typically saturate
    /// neither storage nor the coordinator silo. Set to <c>1</c> for the most
    /// conservative behavior, or higher when many shards are simultaneously
    /// hot and target storage can absorb the extra drain traffic.
    /// </summary>
    public int MaxConcurrentAutoSplits { get; set; } = DefaultMaxConcurrentAutoSplits;

    /// <summary>Default value for <see cref="MaxConcurrentAutoSplits"/> (2).</summary>
    public const int DefaultMaxConcurrentAutoSplits = 2;

    /// <summary>
    /// Optional cluster-wide ceiling on the total number of autonomic shard
    /// splits that may be in flight concurrently across <em>all</em> trees.
    /// <para>
    /// <c>null</c> (the default) disables admission limiting by the cluster gate:
    /// each tree's autonomic monitor enforces only its own <see cref="MaxConcurrentAutoSplits"/>.
    /// The monitor still publishes its split-footprint while splits are in flight
    /// (and once more to clear it) so scaling and diagnostics can see active work;
    /// an idle tree with no split in flight issues no extra cluster-gate RPC.
    /// </para>
    /// <para>
    /// A positive value opts in to a cluster-wide admission gate that caps the
    /// aggregate number of concurrently draining splits regardless of how many
    /// trees are simultaneously hot. Because <c>HotShardMonitorGrain</c> is keyed
    /// by tree, the per-tree <see cref="MaxConcurrentAutoSplits"/> cannot see
    /// splits happening on other trees; in a multi-tenant or many-tree cluster
    /// the summed drain I/O can saturate the storage provider even though no
    /// single tree exceeds its own cap. The cluster ceiling is enforced
    /// <em>in addition to</em> each tree's <see cref="MaxConcurrentAutoSplits"/>
    /// and can only ever <em>lower</em> the number of splits a tree triggers,
    /// never raise it. Admission records heartbeat footprints with a time-to-live
    /// of about three <see cref="HotShardSampleInterval"/> samples. A crashed or
    /// abandoned split stops refreshing its footprint, so its slot ages out rather
    /// than wedging splitting cluster-wide.
    /// </para>
    /// <para>
    /// Mirrors the <c>null</c> = disabled, zero-overhead-when-unset idiom used by
    /// <see cref="MaxCacheValueBytes"/>.
    /// </para>
    /// </summary>
    public int? MaxClusterConcurrentAutoSplits { get; set; } = DefaultMaxClusterConcurrentAutoSplits;

    /// <summary>Default value for <see cref="MaxClusterConcurrentAutoSplits"/> (<c>null</c> - the cluster-wide split gate is disabled).</summary>
    public static readonly int? DefaultMaxClusterConcurrentAutoSplits = null;

    /// <summary>
    /// Maximum number of parallel <see cref="Orleans.Lattice.BPlusTree.ITreeShardSplitGrain"/> splits
    /// that an online reshard (<see cref="ILattice.ReshardAsync"/>) may drive
    /// concurrently. Each split drains one physical shard's upper-half
    /// virtual slots into a newly allocated target shard; running several
    /// in parallel shortens total reshard time at the cost of proportionally
    /// higher background drain I/O. A growing reshard counts every in-flight
    /// per-shard migration on the tree against this cap before dispatching more;
    /// autonomic splitting stands down while a reshard is running. A shrinking
    /// reshard keeps up to this many consolidation folds in flight.
    /// </summary>
    public int MaxConcurrentMigrations { get; set; } = DefaultMaxConcurrentMigrations;

    /// <summary>Default value for <see cref="MaxConcurrentMigrations"/> (4).</summary>
    public const int DefaultMaxConcurrentMigrations = 4;

    /// <summary>
    /// Maximum number of parallel per-shard drains that an online snapshot
    /// (<see cref="ILattice.SnapshotAsync"/> in <see cref="SnapshotMode.Online"/>)
    /// may dispatch concurrently. Each drain reads one source shard's leaf
    /// chain and bulk-loads it into the corresponding destination shard while
    /// live writes continue to mirror via the shadow-forwarding primitive.
    /// Higher values shorten total snapshot duration at the cost of
    /// proportionally higher background drain I/O and memory on the
    /// coordinator silo. The snapshot remains crash-safe and idempotent
    /// under any cap - re-running converges via CRDT LWW.
    /// </summary>
    public int MaxConcurrentDrains { get; set; } = DefaultMaxConcurrentDrains;

    /// <summary>Default value for <see cref="MaxConcurrentDrains"/> (4).</summary>
    public const int DefaultMaxConcurrentDrains = 4;

    /// <summary>
    /// Maximum number of parallel per-shard baseline captures that opening a
    /// snapshot-isolated (point-in-time) cursor may dispatch concurrently.
    /// Opening such a cursor freezes a per-shard baseline on every physical
    /// shard root; each capture walks that shard's whole leaf chain and
    /// materialises its rows on the shard root's non-reentrant turn. Fanning
    /// the capture out to every shard at once therefore blocks every shard
    /// root simultaneously, starving replication applies and reads queued on
    /// those same shard roots. Bounding the fan-out keeps all but
    /// <see cref="MaxConcurrentSnapshotCaptures"/> shard roots free to serve
    /// other work while the open proceeds in waves. Lower values reduce the
    /// per-open blast radius at the cost of a longer open; higher values open
    /// faster but block more shard roots at once. The captured baseline and
    /// its point-in-time consistency are identical under any cap - only the
    /// dispatch schedule changes. Must be at least 1; values below 1 are
    /// clamped to 1 at the open site.
    /// </summary>
    public int MaxConcurrentSnapshotCaptures { get; set; } = DefaultMaxConcurrentSnapshotCaptures;

    /// <summary>Default value for <see cref="MaxConcurrentSnapshotCaptures"/> (4).</summary>
    public const int DefaultMaxConcurrentSnapshotCaptures = 4;

    /// <summary>
    /// Maximum number of per-leaf tail folds that a single shard's snapshot
    /// baseline capture may have in flight at once.
    /// <para>
    /// A capture runs two passes over the shard's leaf chain: it freezes every
    /// leaf, reads one uniform WAL head, then folds each leaf's own
    /// <c>(frontier, capturedHead]</c> tail back on top of its frozen cache and
    /// unions the results. The fold pass dominates the cost, and unlike the
    /// freeze pass it is <i>order-independent</i>: each fold is a self-contained
    /// per-leaf call against an already-captured head, and the union is a
    /// commutative CRDT last-writer-wins merge. Issuing several folds
    /// concurrently therefore shortens the shard root's hold without changing
    /// what the capture produces.
    /// </para>
    /// <para>
    /// This is a different dimension from
    /// <see cref="MaxConcurrentSnapshotCaptures"/>, which bounds how many
    /// <i>shards</i> capture at once. The two multiply into the peak number of
    /// concurrent leaf folds a single snapshot open can dispatch, so raise them
    /// together with that product in mind.
    /// </para>
    /// The materialised baseline is byte-for-byte identical under any value -
    /// results are consumed in leaf-chain order regardless of the order they
    /// complete in, so even the tie-breaking of a donor-orphan collision is
    /// unchanged. Only the dispatch schedule differs. Higher values shorten the
    /// hold but raise the capture's peak memory, because that many folded row
    /// sets are held alongside the accumulating union. Must be at least 1;
    /// values below 1 are clamped to 1 at the fan-out site.
    /// </summary>
    public int MaxConcurrentSnapshotBaselineFolds { get; set; } = DefaultMaxConcurrentSnapshotBaselineFolds;

    /// <summary>Default value for <see cref="MaxConcurrentSnapshotBaselineFolds"/> (4).</summary>
    public const int DefaultMaxConcurrentSnapshotBaselineFolds = 4;

    /// <summary>
    /// Whether a snapshot-isolated cursor open (the <c>OpenSnapshot*CursorAsync</c>
    /// family) is shed fast with a non-automatically-retryable <see cref="LatticeSaturatedException"/>
    /// when the tree's per-silo WAL saturation signal reports
    /// <see cref="WalSaturationState.Saturated"/> at the moment of the open,
    /// before the expensive per-shard baseline capture is fanned out.
    /// <para>
    /// A snapshot open freezes and materialises every shard's leaf chain on the
    /// non-reentrant shard roots - heavier than a single write. Admitting one
    /// into an already-saturated tree piles that work onto roots that are
    /// collapsing under write back-pressure, starving replication applies and
    /// reads queued on the same roots, and a client that retries on the resulting
    /// timeout sustains a scan storm. When enabled (the default), the open is
    /// refused at admission: the caller receives a typed back-pressure error whose
    /// <see cref="LatticeSaturatedException.SaturationSource"/> is
    /// <see cref="LatticeSaturationSource.SnapshotCursorOpen"/>, and the fan-out never starts. Only
    /// <see cref="WalSaturationState.Saturated"/> (the "pause new appends" regime)
    /// sheds; a <see cref="WalSaturationState.Throttled"/> tree is unaffected and
    /// stays browsable, mirroring the atomic-write saga's quiesce gate.
    /// </para>
    /// <para>
    /// Set to <see langword="false"/> to restore the prior behaviour where a
    /// snapshot open always proceeds regardless of the saturation regime. The
    /// signal is a cheap silo-local lookup; the check adds no fan-out.
    /// </para>
    /// </summary>
    public bool ShedSnapshotOpensWhenSaturated { get; set; } = DefaultShedSnapshotOpensWhenSaturated;

    /// <summary>Default value for <see cref="ShedSnapshotOpensWhenSaturated"/> (<see langword="true"/>).</summary>
    public const bool DefaultShedSnapshotOpensWhenSaturated = true;

    /// <summary>
    /// Maximum number of moved-slot entries the split coordinator accumulates
    /// in a single <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.MergeManyAsync"/> call to the
    /// target shard during drain. Larger values reduce per-call overhead;
    /// smaller values bound peak memory on the coordinator silo and the size
    /// of the Orleans grain message. The drain phase remains idempotent under
    /// any chunking - re-running converges via CRDT LWW.
    /// </summary>
    public int SplitDrainBatchSize { get; set; } = DefaultSplitDrainBatchSize;

    /// <summary>Default value for <see cref="SplitDrainBatchSize"/> (1024 entries).</summary>
    public const int DefaultSplitDrainBatchSize = 1024;

    /// <summary>
    /// Minimum age of a tree (since the monitor first activated) before
    /// autonomic splits are allowed. Prevents premature splits during
    /// startup bursts before the workload has stabilised.
    /// </summary>
    public TimeSpan AutoSplitMinTreeAge { get; set; } = DefaultAutoSplitMinTreeAge;

    /// <summary>Default value for <see cref="AutoSplitMinTreeAge"/> (60 seconds).</summary>
    public static readonly TimeSpan DefaultAutoSplitMinTreeAge = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Bound on how many times a strongly-consistent read reconciles against
    /// a concurrent topology change before giving up with
    /// <see cref="InvalidOperationException"/>. <c>ILattice.KeysAsync</c> and
    /// <c>EntriesAsync</c> reconcile in place: each round re-fetches only the
    /// virtual slots that moved during the scan, so the cost is bounded by the
    /// number of in-flight splits, not the size of the tree, and this caps the
    /// number of rounds. <c>CountAsync</c>, <c>CountPerShardAsync</c> and
    /// <c>GetManyAsync</c> instead re-run their fan-out when the shard-map
    /// version moved, or a saga committed, while it was in flight, and this
    /// caps the number of optimistic attempts. <c>GetManyAsync</c> then makes
    /// one bounded decision-gated attempt, preserving atomic visibility without
    /// starving solely because sagas keep committing. Gate loss, expiry or
    /// topology change in that fallback fails with
    /// <see cref="LatticeTransactionOutcomeUnavailableException"/>.
    /// Values below <c>1</c> are treated as
    /// <c>1</c>: a scan still reconciles once, and a count or multi-get makes a
    /// single optimistic attempt.
    /// </summary>
    public int MaxScanRetries { get; set; } = DefaultMaxScanRetries;

    /// <summary>Default value for <see cref="MaxScanRetries"/> (3).</summary>
    public const int DefaultMaxScanRetries = 3;

    /// <summary>
    /// Maximum number of leaves a single shard range-scan page fill may visit
    /// before returning a partial page with more available. Bounds the
    /// <em>work</em> of one grain call rather than only its output.
    /// <para>
    /// A leaf can cost a grain call (plus a snapshot rehydration or WAL replay
    /// when cold) and still contribute nothing to the page, because its entries
    /// were filtered as moved-away by an adaptive split, tombstoned and still
    /// inside <see cref="TombstoneGracePeriod"/>, TTL-expired, or rejected by a
    /// pushed-down predicate. Without this bound a page fill is O(leaves in
    /// range), and since shard reads are deliberately non-reentrant that call
    /// head-of-line-blocks every other request to the shard for its whole
    /// duration (issue 1955).
    /// </para>
    /// <para>
    /// The bound is a pure work bound: it applies whether or not the page has
    /// collected anything, because the run of leaves it exists to bound is
    /// exactly the run that yields nothing. A page fill stops on it only where
    /// it can name a resume position for the caller to continue from, so
    /// forward progress is preserved without disarming the bound (issue 1992).
    /// Raising it trades shard fairness for fewer round trips; setting it to
    /// <c>0</c> or less disables it and restores the unbounded walk. The
    /// default is deliberately well above a dense scan's needs, so a healthy
    /// tree never reaches it.
    /// </para>
    /// </summary>
    public int MaxLeavesPerScanPage { get; set; } = DefaultMaxLeavesPerScanPage;

    /// <summary>Default value for <see cref="MaxLeavesPerScanPage"/> (64 leaves).</summary>
    public const int DefaultMaxLeavesPerScanPage = 64;

    /// <summary>
    /// Wall-clock safety net for a single shard range-scan page fill. Measured
    /// from the first statement of the grain call, so it covers the descent to
    /// the start leaf as well as the leaf walk itself. When a page fill has
    /// spent this long it returns a partial page rather than continuing to hold
    /// the non-reentrant shard.
    /// <para>
    /// <see cref="MaxLeavesPerScanPage"/> is the primary, deterministic bound;
    /// this exists for the case where a small number of leaves are individually
    /// very slow, typically cold activations rehydrating large snapshots, which
    /// a leaf count alone cannot bound. Set to <see cref="TimeSpan.Zero"/> to
    /// disable it and rely on the leaf count alone.
    /// </para>
    /// <para>
    /// This is a <em>graceful</em> bound: it is sampled between leaf reads, so
    /// it can only stop the walk at a point it can resume from, and it cannot
    /// interrupt a single leaf read that never returns. Use
    /// <see cref="MaxScanPageStallDuration"/> for the hard ceiling that can.
    /// </para>
    /// </summary>
    public TimeSpan MaxScanPageDuration { get; set; } = DefaultMaxScanPageDuration;

    /// <summary>Default value for <see cref="MaxScanPageDuration"/> (5 seconds).</summary>
    public static readonly TimeSpan DefaultMaxScanPageDuration = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Hard ceiling on how long a single shard range-scan page fill may hold
    /// its non-reentrant shard root, measured end to end from the first
    /// statement of the grain call.
    /// <para>
    /// <see cref="MaxScanPageDuration"/> is a cooperative bound: it is sampled
    /// between leaf reads, so it cannot bound a single leaf read that is slow
    /// or never returns. When that happens the page fill holds the shard for
    /// as long as that one await takes - 576 seconds against a 5 second budget
    /// in the incident behind issue 2002 - and every other request to the shard
    /// queues behind it. This ceiling closes that gap: when it elapses the call
    /// stops waiting and releases the shard so queued work can drain. Work the
    /// walk had already completed is returned as a short page the caller resumes
    /// from (issues 2585, 2807); a fire that catches the walk with nothing to
    /// show - or on an operation with no meaningful partial, the snapshot
    /// baseline capture and the bounded range delete - faults with
    /// <see cref="ScanPageStalledException"/>, which the caller retries from its
    /// last continuation token. Either way the worst-case hold on a shard
    /// becomes this single number.
    /// </para>
    /// <para>
    /// The ceiling stops the walk as well as the wait. Ending only the wait
    /// releases the shard root's non-reentrancy lock, which is what lets queued
    /// work drain, but it leaves the abandoned page fill running as a detached
    /// continuation: it keeps its place in the leaf chain and, once the read it
    /// was parked on returns, walks on - issuing further leaf calls against the
    /// very leaves whose contention caused the stall, on behalf of a caller
    /// that was already answered seconds earlier. The caller's next request then
    /// contends with its own predecessor's leftovers, which makes the next stall
    /// likelier. Each
    /// walk loop therefore re-reads this deadline between iterations and
    /// unwinds when it has fired, so the work a stall leaks is bounded by the
    /// one read already in flight rather than by the length of the leaf chain.
    /// That leaked work is invisible to every volume bound
    /// (<see cref="MaxLeavesPerScanPage"/> and its siblings) because the walk has
    /// not overrun any of them - it is one await that did not return - and it
    /// is invisible to shard queue depth because it is no longer a request.
    /// See issue 2233.
    /// </para>
    /// <para>
    /// It should sit comfortably above <see cref="MaxScanPageDuration"/> so the
    /// graceful partial-page path is always preferred and this only fires when
    /// that path could not run, and it must sit <em>below</em> the Orleans
    /// response timeout that governs the call. Above that timeout the ceiling
    /// is dead configuration: the caller's own RPC deadline expires first, so
    /// the caller sees a generic Orleans timeout instead of a banked short page
    /// or the typed, retriable <see cref="ScanPageStalledException"/>, and -
    /// worse - nothing releases the shard, which is the very failure this exists
    /// to stop.
    /// </para>
    /// <para>
    /// Because that is a <em>relative</em> constraint, this option defaults to
    /// <c>null</c>, meaning "derive it": the effective ceiling becomes the
    /// silo's configured
    /// <c>SiloMessagingOptions.ResponseTimeout</c> minus
    /// <see cref="DefaultMaxScanPageStallHeadroom"/>, floored so it never drops
    /// below <see cref="MaxScanPageDuration"/>. A deployment that tightens or
    /// relaxes its response timeout therefore keeps a correct ceiling with no
    /// second knob to remember. Set an explicit value to override the
    /// derivation, or <see cref="Timeout.InfiniteTimeSpan"/> to disable the
    /// ceiling and restore the unbounded wait.
    /// </para>
    /// <para>
    /// The derivation reads the <em>local silo's</em> response timeout, which
    /// is the deadline that applies to a silo-to-silo page fill. An external
    /// client with a different <c>ClientMessagingOptions.ResponseTimeout</c> is
    /// not visible from here; a cluster that configures the two differently
    /// should set this option explicitly.
    /// </para>
    /// </summary>
    public TimeSpan? MaxScanPageStallDuration { get; set; }

    /// <summary>
    /// Margin subtracted from the silo's configured response timeout when
    /// <see cref="MaxScanPageStallDuration"/> is left to derive (5 seconds).
    /// <para>
    /// The ceiling has to fire far enough ahead of the caller's RPC deadline
    /// that the fault is built and marshalled back while the caller is still
    /// listening, so the operator sees a typed
    /// <see cref="ScanPageStalledException"/> naming the stalled phase rather
    /// than an anonymous Orleans timeout.
    /// </para>
    /// </summary>
    public static readonly TimeSpan DefaultMaxScanPageStallHeadroom = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum number of source leaves a background coordinator - the split
    /// drain, the cross-tree merge drain, or the online snapshot copy - visits
    /// in a single pass before persisting its resume cursor and yielding.
    /// <para>
    /// These walks do not hold a shard root, so they cannot head-of-line-block
    /// user traffic the way an unbounded read walk can. What they do hold is
    /// their own non-reentrant coordinator, so an unbounded pass over a
    /// thousand-leaf shard makes that coordinator unable to answer a progress
    /// query or honour a cancellation for the whole sweep, buffers the sweep's
    /// working set for its whole duration, and puts the entire sweep at risk
    /// from a single interruption. Bounding the pass turns all three into
    /// steady background work resumable from a persisted key cursor
    /// (issue 1973).
    /// </para>
    /// <para>
    /// Raising it drains faster at the cost of longer individual turns; setting
    /// it to <c>0</c> or less disables the bound and restores the unbounded
    /// walk. It does not govern the authoritative post-freeze sweeps, which are
    /// deliberately unbounded because the shard they read can no longer change
    /// and re-opening a freeze window across many ticks would cost real
    /// availability for no correctness gain.
    /// </para>
    /// </summary>
    public int BackgroundDrainLeavesPerPass { get; set; } = DefaultBackgroundDrainLeavesPerPass;

    /// <summary>Default value for <see cref="BackgroundDrainLeavesPerPass"/> (64 leaves).</summary>
    public const int DefaultBackgroundDrainLeavesPerPass = 64;

    /// <summary>
    /// Wall-clock safety net for a single background coordinator drain pass.
    /// When a pass has spent this long it persists its resume cursor and yields
    /// at the next leaf boundary that offers one.
    /// <para>
    /// <see cref="BackgroundDrainLeavesPerPass"/> is the primary, deterministic
    /// bound; this exists for the case where a small number of leaves are
    /// individually very slow - cold activations rehydrating large snapshots,
    /// or a fan-out merge into many target shards - which a leaf count alone
    /// cannot bound. Set to <see cref="TimeSpan.Zero"/> to disable it and rely
    /// on the leaf count alone.
    /// </para>
    /// </summary>
    public TimeSpan BackgroundDrainMaxDuration { get; set; } = DefaultBackgroundDrainMaxDuration;

    /// <summary>Default value for <see cref="BackgroundDrainMaxDuration"/> (10 seconds).</summary>
    public static readonly TimeSpan DefaultBackgroundDrainMaxDuration = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long an open stateful cursor may remain idle before it is
    /// automatically cleaned up. On every <c>Open</c> / <c>Next</c> /
    /// <c>DeleteRangeStep</c> call, the cursor grain refreshes a grain
    /// reminder set to fire after this interval; if the reminder ever fires
    /// (no activity for the full window) the grain clears its persisted
    /// state, unregisters the reminder, and deactivates. Protects against
    /// leaked cursor state from clients that open a cursor and never call
    /// <c>CloseCursorAsync</c>. Set to <see cref="Timeout.InfiniteTimeSpan"/>
    /// to disable automatic cleanup. Minimum effective interval is
    /// <c>1 minute</c> (Orleans reminder granularity).
    /// </summary>
    public TimeSpan CursorIdleTtl { get; set; } = DefaultCursorIdleTtl;

    /// <summary>Default value for <see cref="CursorIdleTtl"/> (48 hours).</summary>
    public static readonly TimeSpan DefaultCursorIdleTtl = TimeSpan.FromHours(48);

    /// <summary>
    /// How long a completed atomic-write saga retains its persisted
    /// state for idempotent re-invocation by the client. After the retention
    /// window elapses, a grain reminder fires, the saga's state is cleared,
    /// and the coordinator grain deactivates. A client that re-issues a
    /// <c>SetManyAtomicAsync</c> call with the same <c>operationId</c>
    /// within this window will see the original result (success or the
    /// original failure exception); after the window expires, a re-issue
    /// starts a new saga. Set to <see cref="Timeout.InfiniteTimeSpan"/> to
    /// disable automatic cleanup and retain saga state indefinitely.
    /// Minimum effective interval is <c>1 minute</c> (Orleans reminder
    /// granularity).
    /// </summary>
    public TimeSpan AtomicWriteRetention { get; set; } = DefaultAtomicWriteRetention;

    /// <summary>Default value for <see cref="AtomicWriteRetention"/> (48 hours).</summary>
    public static readonly TimeSpan DefaultAtomicWriteRetention = TimeSpan.FromHours(48);

    /// <summary>
    /// The lease duration <see cref="Orleans.Lattice.ILatticeLockGrain"/> grants
    /// when an acquire supplies a non-positive
    /// <see cref="Orleans.Lattice.LockAcquireRequest.LeaseDuration"/> (or a
    /// non-positive duration to
    /// <see cref="Orleans.Lattice.ILatticeLockGrain.TryAcquireAsync"/>), i.e. when
    /// the caller defers to the server default. A holder that neither renews nor
    /// releases before its lease elapses has the lock reclaimed and handed to the
    /// next FIFO waiter, so this value bounds how long a crashed holder can wedge
    /// the lock. Must be positive.
    /// </summary>
    public TimeSpan DefaultLockLeaseDuration { get; set; } = DefaultLockLeaseDurationValue;

    /// <summary>Default value for <see cref="DefaultLockLeaseDuration"/> (30 seconds).</summary>
    public static readonly TimeSpan DefaultLockLeaseDurationValue = TimeSpan.FromSeconds(30);

    /// <summary>
    /// The upper bound <see cref="Orleans.Lattice.ILatticeLockGrain"/> clamps every
    /// granted or renewed lease to. A caller cannot pin a lock for longer than this
    /// even by requesting a larger duration; the grant is silently capped so a
    /// misconfigured client cannot hold a contended lock for hours. Must be
    /// positive and at least <see cref="DefaultLockLeaseDuration"/>.
    /// </summary>
    public TimeSpan MaxLockLeaseDuration { get; set; } = MaxLockLeaseDurationValue;

    /// <summary>Default value for <see cref="MaxLockLeaseDuration"/> (5 minutes).</summary>
    public static readonly TimeSpan MaxLockLeaseDurationValue = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Retention window for a terminal atomic-action (saga) coordinator's state
    /// after <see cref="Orleans.Lattice.IAtomicActionGrain.ExecuteAsync"/> reaches a
    /// terminal outcome. A re-issue of the same operation id within this window
    /// returns the memoized outcome (idempotent re-invocation); after it expires
    /// the coordinator clears its persisted state and a re-issue starts a new saga.
    /// Set to <see cref="Timeout.InfiniteTimeSpan"/> to retain saga state
    /// indefinitely. Minimum effective interval is <c>1 minute</c> (Orleans
    /// reminder granularity).
    /// </summary>
    public TimeSpan AtomicActionRetention { get; set; } = DefaultAtomicActionRetention;

    /// <summary>Default value for <see cref="AtomicActionRetention"/> (48 hours).</summary>
    public static readonly TimeSpan DefaultAtomicActionRetention = TimeSpan.FromHours(48);

    /// <summary>
    /// The maximum number of steps an atomic-action plan submitted to
    /// <see cref="Orleans.Lattice.IAtomicActionGrain.ExecuteAsync"/> may contain. A
    /// plan exceeding this bound is rejected before the saga starts so a
    /// pathological plan cannot pin an activation for an unbounded time. Must be
    /// positive.
    /// </summary>
    public int MaxAtomicActionSteps { get; set; } = DefaultMaxAtomicActionSteps;

    /// <summary>Default value for <see cref="MaxAtomicActionSteps"/> (64).</summary>
    public const int DefaultMaxAtomicActionSteps = 64;

    /// <summary>
    /// The maximum size, in bytes, of a single custom step's argument payload in an
    /// atomic-action plan. A step whose payload exceeds this bound is rejected
    /// before the saga starts so a wire- or storage-supplied payload cannot bloat
    /// persisted saga state without bound. Must be positive.
    /// </summary>
    public int MaxAtomicActionArgsBytes { get; set; } = DefaultMaxAtomicActionArgsBytes;

    /// <summary>Default value for <see cref="MaxAtomicActionArgsBytes"/> (32 KiB).</summary>
    public const int DefaultMaxAtomicActionArgsBytes = 32 * 1024;

    /// <summary>
    /// How long a completed saga's commit/abort decision persists as a
    /// tombstone in the saga decision registry that owns its transaction id
    /// (the transaction registry - one per tree, or one per registry shard
    /// when <see cref="TxRegistryShardCount"/> is above one) after
    /// the saga forgets the decision once its terminal fan-out is done.
    /// Within the window the registry keeps reporting the recorded
    /// decision; after it - unless an open cursor's snapshot pin still holds
    /// the decision - status reads report the outcome as indeterminate
    /// until a later prune removes the row, and from then on as though no
    /// decision had been recorded.
    /// Covers the race window where a
    /// concurrent shard split's retroactive sweep of in-flight prepared
    /// writes installs a pending bucket on a destination shard <i>after</i>
    /// the saga's terminal fan-out (and after the saga's bounded late-pickup
    /// re-fetch of its participants) but <i>before</i>
    /// the saga forgets its decision: with a non-zero retention, the
    /// sweep's post-sweep cleanup pass can still read the saga's
    /// outcome from the registry and apply the terminal directly,
    /// draining the orphan pending bucket. Default is 60 seconds - long
    /// enough to absorb typical sweep durations while bounding the
    /// registry's persisted footprint. Set to <see cref="TimeSpan.Zero"/>
    /// to disable tombstoning entirely (legacy behaviour: forgetting a
    /// decision removes it immediately, restoring the original semantic
    /// from before the tombstone feature shipped). Increase for
    /// environments where sweep completion can exceed 60 seconds (very
    /// large shards or cascading split storms under sustained write load).
    /// </summary>
    public TimeSpan TxDecisionRetention { get; set; } = DefaultTxDecisionRetention;

    /// <summary>Default value for <see cref="TxDecisionRetention"/> (60 seconds).</summary>
    public static readonly TimeSpan DefaultTxDecisionRetention = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Fail-safe admission bound on the size of the per-tree transaction
    /// registry's persisted row, in estimated
    /// serialised bytes. The registry persists its whole state as one grain-state
    /// row, rewritten on every group-committed write, and that row carries one
    /// tombstone per saga completed within <see cref="TxDecisionRetention"/>. It
    /// therefore grows linearly with the sustained saga rate: at the default
    /// 60-second retention and the measured JSON cost of roughly 116 bytes per
    /// tombstone, the row reaches the ~1 MB Azure Table entity limit at about
    /// 8 600 retained tombstones, which is a sustained rate of about 143 sagas/s.
    /// Past that point every registry write would fail and every atomic saga on
    /// the tree would stall.
    /// <para>
    /// When the registry's running estimate of its own row size (an O(1)
    /// count-weighted estimate, never a re-serialisation) is at or above this
    /// budget, a <b>new</b> atomic-write saga is refused with a
    /// <see cref="LatticeSaturatedException"/> whose
    /// <see cref="LatticeSaturatedException.SaturationSource"/> is
    /// <see cref="LatticeSaturationSource.TxRegistryCapacity"/>. The refusal
    /// happens before the saga persists its execute phase or touches any shard,
    /// so nothing is written and the caller may retry with the same operation id
    /// once capacity returns. Sagas already admitted are never refused: commit,
    /// abort, forget, and status reads always proceed, and expired tombstones are
    /// reclaimed on the refusal path itself, so admission resumes as soon as
    /// tombstones age out of <see cref="TxDecisionRetention"/>.
    /// </para>
    /// <para>
    /// The budget applies to <b>each registry shard</b> separately (see
    /// <see cref="TxRegistryShardCount"/>): every shard persists its own row and
    /// admits against its own estimate, so the per-tree ceiling scales with the
    /// shard count. The default of 768 KiB (75% of 1 MiB) admits roughly 6 100
    /// retained tombstones per shard at the conservative 128-byte weight the
    /// estimate uses, which is about 100 sustained sagas/s per shard under the
    /// default retention, or about 800 sagas/s per tree with eight shards. The bound exists to turn a silent storage-limit stall into an
    /// attributed, retryable back-pressure signal. Set <see langword="null"/> to
    /// disable the bound (the pre-bound behaviour); a storage provider with no
    /// per-row limit, or a tree that never runs atomic sagas, loses nothing by
    /// leaving it enabled.
    /// </para>
    /// <para>
    /// Those figures hold for single-tree sagas, and for cross-tree sub-sagas on
    /// a host without replication. On a host with replication enabled each
    /// cross-tree sub-saga also keeps a cross-tree membership (its operation id,
    /// participant trees, and decision stamps and sequences, about 1.1 KiB of
    /// JSON, weighted at 1 280 bytes) in its tree's registry for as long as its
    /// tombstone, so a shard retains only about 530 cross-tree decisions: about
    /// 9 sustained cross-tree sagas/s per shard at the default budget and
    /// retention, fewer when a slow-trimming write-ahead log holds tombstones
    /// longer. Raise <see cref="TxRegistryShardCount"/> on a replicated tree
    /// that runs cross-tree writes faster than that.
    /// </para>
    /// </summary>
    public long? TxRegistryAdmissionBudgetBytes { get; set; } = DefaultTxRegistryAdmissionBudgetBytes;

    /// <summary>Default value for <see cref="TxRegistryAdmissionBudgetBytes"/> (768 KiB, 786 432 bytes).</summary>
    public const long DefaultTxRegistryAdmissionBudgetBytes = 768 * 1024;

    /// <summary>
    /// Number of saga decision registry shards new atomic-write sagas are minted
    /// across, per tree. Each shard is a separate transaction registry grain
    /// activation with its own persisted row, its own
    /// <see cref="TxRegistryAdmissionBudgetBytes"/> admission budget, and its own
    /// decisions revision, so the sustained atomic-saga rate a single tree can
    /// retain within <see cref="TxDecisionRetention"/> scales linearly with this
    /// value.
    /// <para>
    /// <b>Opt-in, and only once every silo runs a version that understands
    /// sharded ids.</b> The default of <c>1</c> keeps the pre-sharding layout:
    /// one registry per tree, keyed by the bare tree id, and plain transaction ids
    /// that always route to it, so a cluster mid-way through a rolling upgrade -
    /// where an older silo resolves every txid against the bare-tree-id registry
    /// - behaves exactly as before. Raise it only after the whole cluster (and any
    /// replication peer that applies this cluster's sagas) runs this version.
    /// </para>
    /// <para>
    /// The value only decides which shards <b>new</b> transaction ids are minted
    /// across. A saga's shard is stamped into its transaction id when the id is
    /// minted, and every later registry call for that saga - from the saga
    /// coordinator, a leaf resolving a pending intent, a shard root, a split, or a
    /// replication receiver - routes by the stamped index alone, never by this
    /// setting. Tree-wide reads (multi-key <c>GetManyAsync</c> reads, scans,
    /// cursors, backups, replication bootstrap) cover every shard up to the
    /// tree's durable shard high-water mark, which a shard raises before its
    /// first write, plus the legacy registry. Silos configured with different
    /// values therefore agree on every read, and changing the value in either
    /// direction on a live cluster is safe: raising it spreads new sagas across
    /// more shards, and lowering it (to <c>1</c> included) reroutes nothing and
    /// still reads every shard already written to.
    /// </para>
    /// <para>
    /// Sagas minted before an upgrade (or under a value of <c>1</c>) keep routing
    /// to the legacy registry, which the tree-wide reads always include, so
    /// enabling sharding needs no migration and the legacy row drains within one
    /// retention window. A value of <c>8</c> lifts the per-tree ceiling from about
    /// 100 to about 800 sustained sagas/s at the default budget and retention,
    /// while keeping a tree-wide read at nine registry calls, which a per-silo
    /// coalescer shares across concurrent reads. Must be between <c>1</c> and
    /// <see cref="MaxTxRegistryShardCount"/>. Read from the global (unnamed)
    /// options.
    /// </para>
    /// </summary>
    public int TxRegistryShardCount { get; set; } = DefaultTxRegistryShardCount;

    /// <summary>Default value for <see cref="TxRegistryShardCount"/> (1, the unsharded legacy layout).</summary>
    public const int DefaultTxRegistryShardCount = 1;

    /// <summary>Upper bound for <see cref="TxRegistryShardCount"/> (256): the shard index is stamped into one byte of the transaction id.</summary>
    public const int MaxTxRegistryShardCount = 256;

    /// <summary>
    /// Hard cap on how long the per-tree transaction registry will retain a
    /// point-in-time snapshot pin recorded for a
    /// <see cref="LatticeCursorSpec.PointInTime"/> cursor. The cursor refreshes
    /// its pin on every <c>Next*Async</c> step (a delete-range cursor cannot be
    /// point-in-time); a cursor that misses a refresh window
    /// past this TTL has its pin expired by the registry's own prune pass,
    /// and the next step throws
    /// <see cref="LatticeCursorSnapshotExpiredException"/>. Acts as a
    /// defence-in-depth bound against reminder-service degradation or
    /// <c>CursorIdleTtl = Timeout.InfiniteTimeSpan</c> configurations that
    /// would otherwise leave a forgotten cursor pinning registry decisions
    /// forever. Default 7 days. The minimum effective interval is
    /// <see cref="TxDecisionRetention"/> - a pin shorter than the tombstone
    /// retention is silently floored, because the registry's own
    /// tombstone-prune pass already covers anything shorter. A non-positive
    /// value (for example <see cref="Timeout.InfiniteTimeSpan"/>) disables the
    /// cap: the pin then does not expire and is released when its cursor closes.
    /// </summary>
    public TimeSpan MaxCursorSnapshotPinTtl { get; set; } = DefaultMaxCursorSnapshotPinTtl;

    /// <summary>Default value for <see cref="MaxCursorSnapshotPinTtl"/> (7 days).</summary>
    public static readonly TimeSpan DefaultMaxCursorSnapshotPinTtl = TimeSpan.FromDays(7);

    /// <summary>
    /// Absolute footprint cap on the union of saga decisions pinned by all
    /// active <see cref="LatticeCursorSpec.PointInTime"/> cursors against a
    /// single saga-decision registry shard. With the default single shard this
    /// is one cap for the tree; with sharding, each touched shard and the
    /// legacy registry enforce their own cap. Opening a new point-in-time
    /// cursor (a <see cref="LatticeCursorSpec"/> with <c>PointInTime</c> set) whose snapshot would push a
    /// touched shard's pinned-decision footprint over this cap throws
    /// <see cref="LatticeCursorRegistryPinExhaustedException"/> rather than
    /// silently degrading or growing unbounded. <c>Next*Async</c> on an
    /// already-open cursor never throws for pin-exhaustion reasons.
    /// Default 100 000 decisions.
    /// </summary>
    public int MaxPinnedSagaDecisions { get; set; } = DefaultMaxPinnedSagaDecisions;

    /// <summary>Default value for <see cref="MaxPinnedSagaDecisions"/> (100 000).</summary>
    public const int DefaultMaxPinnedSagaDecisions = 100_000;

    /// <summary>
    /// Per-shard cap on the rows a zero-observable-writes snapshot cursor
    /// materialises, checked at <c>OpenSnapshot*Async</c> time. The open
    /// fan-out captures a frozen baseline of every physical shard's whole
    /// projection, whatever range the cursor covers, and fails fast with
    /// <see cref="LatticeSnapshotReplayBudgetExceededException"/> when the
    /// deepest shard's baseline row count exceeds this cap, so a snapshot
    /// cursor cannot be opened against a shard whose projection is too
    /// large to hold for the cursor. The gate refuses the cursor, not the
    /// capture: it is checked after every baseline has already been captured
    /// and seeded in memory. The cost is the materialised baseline
    /// row count rather than the captured WAL head, because after a WAL GC
    /// trim the head can be arbitrarily large while the projection is
    /// small. Must be at least <c>1</c>; use a large value to make the gate
    /// effectively non-binding.
    /// <para>
    /// The cap is the snapshot analogue of
    /// <see cref="MaxLeafReplayEntries"/>, which bounds activation-
    /// time replay on a single leaf. Default 10 000 000 records.
    /// </para>
    /// </summary>
    public long MaxSnapshotReplayEntries { get; set; } = DefaultMaxSnapshotReplayEntries;

    /// <summary>Default value for <see cref="MaxSnapshotReplayEntries"/> (10 000 000).</summary>
    public const long DefaultMaxSnapshotReplayEntries = 10_000_000L;

    /// <summary>
    /// Reserved idle-eviction window for transient per-shard snapshot leaf grains.
    /// The current runtime does not read this option; snapshot leaves idle-evict
    /// under Orleans activation collection policy instead. Kept for configuration
    /// compatibility until a dedicated runtime-controlled snapshot-leaf eviction
    /// path is wired.
    /// </summary>
    public TimeSpan SnapshotLeafIdleTtl { get; set; } = DefaultSnapshotLeafIdleTtl;

    /// <summary>Default value for <see cref="SnapshotLeafIdleTtl"/> (30 minutes).</summary>
    public static readonly TimeSpan DefaultSnapshotLeafIdleTtl = TimeSpan.FromMinutes(30);

    /// <summary>
    /// Leak-guard retention window for the durable per-cursor, per-shard frozen
    /// baselines persisted by a zero-observable-writes snapshot cursor. A
    /// snapshot cursor seeds its baselines into transient snapshot leaves in
    /// memory at open and only flushes them to the durable
    /// <c>ISnapshotBaselineStorageGrain</c> store lazily, once a scan must
    /// survive past its first page (issue #916). The normal lifecycle deletes
    /// each baseline when the cursor closes or its idle TTL expires; this
    /// retention window is the backstop for the abnormal case where neither
    /// fires - a client that crashes or abandons a multi-page continuation token
    /// without closing the cursor.
    /// <para>
    /// Implemented as a sliding self-clear reminder on each baseline row: a
    /// still-active scan slides the window forward (throttled, so the reminder
    /// table is not rewritten on every page), while an abandoned baseline is
    /// reclaimed automatically once the window elapses with no activity. It also
    /// bounds the maximum lifetime of a paused-then-resumed snapshot: a scan
    /// idle longer than this window loses its baseline and must reopen. Default
    /// 6 hours; set to <see cref="Timeout.InfiniteTimeSpan"/> to disable the
    /// leak guard (baselines then rely solely on the close / idle-TTL delete).
    /// </para>
    /// </summary>
    public TimeSpan SnapshotBaselineTtl { get; set; } = DefaultSnapshotBaselineTtl;

    /// <summary>Default value for <see cref="SnapshotBaselineTtl"/> (6 hours).</summary>
    public static readonly TimeSpan DefaultSnapshotBaselineTtl = TimeSpan.FromHours(6);

    /// <summary>
    /// Optional retention window for <see cref="Orleans.Lattice.VersionVector"/>
    /// entries. <b>Currently inert:</b> no code path reads this option, so
    /// setting it prunes nothing. The pruning primitive it describes,
    /// <see cref="Orleans.Lattice.VersionVector.PruneOlderThan(long)"/>, drops
    /// replica entries whose wall-clock tick falls before a cutoff (for
    /// example <c>UtcNow - VersionVectorRetention</c>) and can be called
    /// directly.
    /// <para>
    /// Defaults to <see cref="Timeout.InfiniteTimeSpan"/> (no pruning) to
    /// preserve wire and state compatibility. Pruning must be applied
    /// consistently across replicas that merge against each other,
    /// otherwise a short-retention replica will keep reinstating entries
    /// from a long-retention peer. Values below
    /// <see cref="DefaultMinVersionVectorRetention"/> are typically
    /// unsafe on networks where clock skew exceeds the window.
    /// </para>
    /// </summary>
    public TimeSpan VersionVectorRetention { get; set; } = DefaultVersionVectorRetention;

    /// <summary>Default value for <see cref="VersionVectorRetention"/> (disabled).</summary>
    public static readonly TimeSpan DefaultVersionVectorRetention = Timeout.InfiniteTimeSpan;

    /// <summary>
    /// Practical lower bound for <see cref="VersionVectorRetention"/> below
    /// which pruning may drop entries that are still causally relevant. Not
    /// enforced - provided as a reference constant.
    /// </summary>
    public static readonly TimeSpan DefaultMinVersionVectorRetention = TimeSpan.FromHours(1);

    /// <summary>
    /// How long an assembled <see cref="TreeDiagnosticReport"/> is held in-memory
    /// by the diagnostics grain before a fresh fan-out is performed. Short
    /// windows deliver near-live data at the cost of extra shard traffic under
    /// dashboard polling; longer windows smooth out diagnostics load.
    /// Shallow and deep reports are cached independently. Set to
    /// <see cref="TimeSpan.Zero"/> to disable caching entirely (every call
    /// fans out). The cache is automatically invalidated whenever the
    /// diagnostics grain observes a new split event via
    /// <c>ILatticeStats.RecordSplitAsync</c>.
    /// </summary>
    public TimeSpan DiagnosticsCacheTtl { get; set; } = DefaultDiagnosticsCacheTtl;

    /// <summary>Default value for <see cref="DiagnosticsCacheTtl"/> (5 seconds).</summary>
    public static readonly TimeSpan DefaultDiagnosticsCacheTtl = TimeSpan.FromSeconds(5);

    /// <summary>
    /// When <c>true</c>, Lattice publishes <see cref="LatticeTreeEvent"/> notifications
    /// on an Orleans stream (namespace <see cref="LatticeEventConstants.StreamNamespace"/>)
    /// covering per-key writes, atomic-write completions, splits, compactions,
    /// snapshots, resizes, reshards, and tree-lifecycle transitions. Consumers
    /// subscribe via <c>LatticeExtensions.SubscribeToEventsAsync</c>; publication
    /// is fire-and-forget and log-and-swallow, so a missing or misconfigured
    /// provider never breaks the write path. Opt in per tree.
    /// </summary>
    public bool PublishEvents { get; set; } = DefaultPublishEvents;
    /// <summary>Default value for <see cref="PublishEvents"/> (<c>false</c>).</summary>
    public const bool DefaultPublishEvents = false;

    /// <summary>
    /// Name of the Orleans stream provider used to publish and subscribe to
    /// <see cref="LatticeTreeEvent"/>. Defaults to <c>"Default"</c>, matching
    /// the conventional name used by <c>siloBuilder.AddMemoryStreams("Default")</c>.
    /// The same name must be used on the client (subscribers) and on every
    /// silo (publishers).
    /// </summary>
    public string EventStreamProviderName { get; set; } = DefaultEventStreamProviderName;

    /// <summary>Default value for <see cref="EventStreamProviderName"/> (<c>"Default"</c>).</summary>
    public const string DefaultEventStreamProviderName = "Default";

    /// <summary>
    /// Soft budget on the number of entries a leaf grain expects to replay
    /// through its projection rebuild seam (<c>ILeafProjection.Apply</c>) at
    /// activation time. Bounds the <i>expected</i> replay cost when a leaf
    /// reactivates after an extended outage and the gap between its persisted
    /// projection checkpoint and the current write-ahead-log head grows large.
    /// <para>
    /// <b>Exceeding this budget is not an error.</b> When the gap is larger
    /// than the budget but the WAL still covers every offset the leaf needs,
    /// the leaf replays anyway - the result is identical, just slower - and
    /// the overrun is reported as a warning plus the
    /// <c>orleans.lattice.leaf.activation_replays_over_budget</c> counter.
    /// Replay cost is bounded on the read side by
    /// <see cref="WalReplayMaxRecordsPerTurn"/> (which yields between turns)
    /// and by <see cref="WalMaterialiserMaxConcurrentReplays"/>.
    /// </para>
    /// <para>
    /// <b>This budget is per leaf and counted after the per-leaf range
    /// filter</b> (<c>ShouldApplyDuringReplay</c>), which is what makes it
    /// comparable to the seam it is named after. The classifier's cheap
    /// pre-check compares the <i>partition-wide</i> WAL gap against it, and
    /// that gap is shared by every leaf pinned to the partition; it is a sound
    /// upper bound (a leaf can never apply more than the gap) but it can
    /// overstate a single leaf's work by the partition's leaf fan-out. Nothing
    /// confirms or acts on that pre-check: the leaf tail-replays whatever it
    /// returns, and its only side effect is skipping the snapshot-pending
    /// advisory. The warning and the counter are emitted solely on the exact
    /// per-leaf count taken during the replay (issues #2149, #2275), so a
    /// warning always reflects real per-leaf work over budget.
    /// </para>
    /// <para>
    /// Before issue #1738 an overrun was fatal: it surfaced
    /// <see cref="LeafProjectionStaleException"/> and left the tree
    /// permanently un-activatable even though its data was fully intact. A
    /// cost guardrail must never be more destructive than the cost it guards
    /// against, so the budget is now advisory. Persistent overruns mean the
    /// materialiser is checkpointing too slowly for the write rate - tune
    /// <see cref="MaterialiserCheckpointInterval"/> /
    /// <see cref="MaterialiserCheckpointEntries"/>, or raise this budget.
    /// </para>
    /// </summary>
    public int MaxLeafReplayEntries { get; set; } = DefaultMaxLeafReplayEntries;

    /// <summary>Default value for <see cref="MaxLeafReplayEntries"/> (10 000).</summary>
    public const int DefaultMaxLeafReplayEntries = 10_000;

    /// <summary>
    /// Maximum number of unresolved replay-work records
    /// (<c>UnresolvedReplayWorkEntry</c>) a leaf will carry in its durable
    /// state so its incremental flush ceiling may advance past them
    /// (issue #2165).
    /// <para>
    /// A leaf's flush ceiling is clamped below every unresolved saga prepare
    /// and every undrained deferred terminal, because neither survives an
    /// activation teardown in memory. Recording that work durably removes the
    /// need to re-read it, which is what lets a partition that never wins the
    /// single pass-1 drain slot bank forward progress instead of replaying the
    /// identical range on every activation. The records are struck off as the
    /// work resolves, so in the steady state the list is empty and this bound
    /// is never approached. A record a stored snapshot already claims past stays
    /// until a snapshot holds its effect (issue #6964); it takes no slot of this
    /// bound, and the list as a whole stops accepting deferred terminals at twice it.
    /// </para>
    /// <para>
    /// The bound exists for the pathological case only: a stream of sagas
    /// whose terminals never arrive would otherwise grow the persisted leaf
    /// row without limit. It bounds the <b>deferred terminals</b> alone. A
    /// deferred terminal dropped at the bound is safe because pass 2 re-reads
    /// and drains it, so the fall-back to the pre-#2165 clamping behaviour is
    /// transient - slow but never unsafe.
    /// </para>
    /// <para>
    /// A resident unresolved <b>prepare</b> is recorded unconditionally and is
    /// never dropped at the bound (issue #2183). Nothing drains a prepare whose
    /// saga never terminates, so dropping one would pin the flush ceiling at
    /// <c>(prepare - 1)</c> permanently and the leaf would bank no durable
    /// forward progress at all. A retried batch's newest prepare for a key replaces
    /// the earlier ones (issue #7020). Past the bound the row is therefore allowed to
    /// grow, and the crossing is reported through
    /// <see cref="LatticeMetrics.LeafUnresolvedPrepareLedgerBeyondCap"/> plus a
    /// once-per-activation warning rather than by capping.
    /// </para>
    /// <para>
    /// Setting this to zero disables the mechanism, restoring the pre-#2165
    /// behaviour in which the clamp is the only thing keeping unresolved work
    /// alive across a teardown. That path still ships - it is what runs once
    /// the bound is reached - so it is guarded independently.
    /// </para>
    /// </summary>
    public int MaxDurableUnresolvedReplayWork { get; set; } = DefaultMaxDurableUnresolvedReplayWork;

    /// <summary>Default value for <see cref="MaxDurableUnresolvedReplayWork"/> (1 024).</summary>
    public const int DefaultMaxDurableUnresolvedReplayWork = 1_024;

    /// <summary>
    /// Maximum interval between durable persistences of a leaf grain's
    /// projection-checkpoint offset (the
    /// <c>ILeafProjection.SetCheckpointOffsetAsync</c> seam introduced
    /// for the WAL-as-sole-commit-point promotion). Checkpoint advances
    /// are coalesced in memory and durably written when whichever of
    /// this interval or <see cref="MaterialiserCheckpointEntries"/>
    /// elapses first; a graceful deactivation flushes any pending
    /// advance synchronously.
    /// <para>
    /// Set to <see cref="TimeSpan.Zero"/> for an every-entry checkpoint
    /// (one extra storage write per applied mutation, but zero replay
    /// on restart) when strict RTO budgets warrant the cost.
    /// <see cref="Timeout.InfiniteTimeSpan"/> disables the time-driven
    /// flush so checkpoints persist only when
    /// <see cref="MaterialiserCheckpointEntries"/> is reached or the
    /// grain deactivates.
    /// </para>
    /// <para>
    /// Crash-recovery cost on a worst-case unflushed checkpoint is
    /// bounded by this interval times the steady-state apply rate.
    /// The seam is live: leaf activation uses the persisted checkpoint to bound
    /// WAL replay, and foreground apply coalesces checkpoint persistence through
    /// this interval and <see cref="MaterialiserCheckpointEntries"/>.
    /// </para>
    /// </summary>
    public TimeSpan MaterialiserCheckpointInterval { get; set; } = DefaultMaterialiserCheckpointInterval;

    /// <summary>Default value for <see cref="MaterialiserCheckpointInterval"/> (5 seconds).</summary>
    public static readonly TimeSpan DefaultMaterialiserCheckpointInterval = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum number of pending checkpoint advances (measured as the
    /// difference between the last requested offset and the last
    /// durably-persisted offset) before the leaf grain forces a
    /// durable persist of the projection checkpoint, even if
    /// <see cref="MaterialiserCheckpointInterval"/> has not yet
    /// elapsed. Bounds the worst-case replay cost on crash recovery
    /// when the steady-state apply rate is high enough that the
    /// time-driven flush has not fired.
    /// </summary>
    public int MaterialiserCheckpointEntries { get; set; } = DefaultMaterialiserCheckpointEntries;

    /// <summary>Default value for <see cref="MaterialiserCheckpointEntries"/> (5 000).</summary>
    public const int DefaultMaterialiserCheckpointEntries = 5_000;

    /// <summary>
    /// Age beyond which a leaf grain's persisted projection checkpoint is
    /// considered stale enough to warrant a warning at activation time.
    /// Compared against the wall-clock age of the persisted checkpoint.
    /// <para>
    /// <b>Advisory only, like <see cref="MaxLeafReplayEntries"/>.</b> An old
    /// checkpoint does not imply the WAL has been trimmed; when the log still
    /// covers the needed window the leaf tail-replays and converges normally.
    /// Only a genuine trim past the checkpoint routes to
    /// <see cref="ProjectionRebuildPolicy"/> (issue #1738).
    /// </para>
    /// <para>
    /// <b>Known gap:</b> the activation path currently passes
    /// <see cref="TimeSpan.Zero"/> as the checkpoint age
    /// (<c>BPlusLeafGrain.ReplayWalSinceCheckpointAsync</c>), because the
    /// persisted checkpoint carries no capture timestamp, so this trigger
    /// never fires from activation today. It is retained because the option is
    /// public API and the detector honours it for any caller that does supply
    /// a real age. Tracked in #1738.
    /// </para>
    /// <para>
    /// Set to <see cref="Timeout.InfiniteTimeSpan"/> to disable the
    /// age-based trigger entirely.
    /// </para>
    /// </summary>
    public TimeSpan LeafProjectionRetention { get; set; } = DefaultLeafProjectionRetention;

    /// <summary>Default value for <see cref="LeafProjectionRetention"/> (7 days).</summary>
    public static readonly TimeSpan DefaultLeafProjectionRetention = TimeSpan.FromDays(7);

    /// <summary>
    /// Proximity threshold, expressed as a fraction in <c>[0.0, 1.0]</c>,
    /// at which a leaf's persisted projection checkpoint is considered
    /// close enough to the WAL tail that a snapshot capture should be
    /// proactively scheduled. The fall-off-log detector evaluates
    /// <c>(checkpoint - tail) / (head - tail) &lt;= LeafSnapshotMargin</c>
    /// after the three hard triggers have been ruled out; when the
    /// inequality holds the detector returns the
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.FallOffLogDecision.SnapshotPending"/> advisory and
    /// the leaf grain itself captures a snapshot of its cache (at
    /// activation, and periodically thereafter while it stays active -
    /// see <see cref="LeafSnapshotReClassifyEveryNCheckpoints"/>). The
    /// advisory is non-fatal: the leaf's own activation path treats it
    /// as a tail replay, so reactivation behaviour is unchanged.
    /// <para>
    /// Set to <c>0.0</c> to disable the proactive-capture advisory
    /// (the hard fall-off triggers continue to apply). Values closer
    /// to <c>1.0</c> drive more aggressive capture; <c>0.30</c> (the
    /// default) keeps capture confined to leaves whose checkpoint is
    /// within the trailing 30% of the readable WAL window.
    /// </para>
    /// </summary>
    public double LeafSnapshotMargin { get; set; } = DefaultLeafSnapshotMargin;

    /// <summary>Default value for <see cref="LeafSnapshotMargin"/> (<c>0.30</c>).</summary>
    public const double DefaultLeafSnapshotMargin = 0.30;

    /// <summary>
    /// Cadence at which an active leaf grain re-classifies its WAL
    /// gap and, on the
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.FallOffLogDecision.SnapshotPending"/> advisory,
    /// drives a proactive snapshot capture. Expressed as the number
    /// of successful checkpoint persists between re-classifications;
    /// the default <c>64</c> means a leaf that has just persisted its
    /// 64th, 128th, 192nd ... checkpoint since activation re-runs the
    /// detector and captures a snapshot if its checkpoint is now
    /// within <see cref="LeafSnapshotMargin"/> of the WAL tail.
    /// <para>
    /// Set to <c>0</c> to disable the periodic re-classification
    /// entirely; only the activation-scoped captures (the
    /// once-per-activation capture driven by the activation-time
    /// advisory, and the one-shot snapshot-coverage-deficit escape that
    /// breaks the frozen-leaf rehydrate livelock) and the coverage-lag
    /// bound of
    /// <see cref="LeafSnapshotMaxCoverageLagSeconds"/> will fire. Those
    /// are not affected by this option.
    /// </para>
    /// <para>
    /// The count is advanced by checkpoint PERSISTS only. A coverage-lag
    /// tick drives the same recheck but never feeds this counter, so this
    /// cadence keeps meaning what it says rather than becoming "every N
    /// persists or ticks".
    /// </para>
    /// </summary>
    public int LeafSnapshotReClassifyEveryNCheckpoints { get; set; } = DefaultLeafSnapshotReClassifyEveryNCheckpoints;

    /// <summary>Default value for <see cref="LeafSnapshotReClassifyEveryNCheckpoints"/> (<c>64</c>).</summary>
    public const int DefaultLeafSnapshotReClassifyEveryNCheckpoints = 64;

    /// <summary>
    /// Upper bound, in seconds, on how long an active leaf may leave its
    /// durable snapshot coverage lagging behind its projection checkpoint.
    /// A leaf that has been active for this long with some partition's
    /// checkpoint ahead of the coverage a durable snapshot records drives a
    /// capture, closing the gap. Set to <c>0</c> to disable.
    /// <para>
    /// This exists because every other capture driver is either
    /// activation-scoped or write-driven, which leaves a live leaf serving
    /// only READS with no driver at all.
    /// <see cref="LeafSnapshotReClassifyEveryNCheckpoints"/> is a cadence in
    /// successful checkpoint PERSISTS, and a persist requires a checkpoint
    /// advance, which requires a write; so a leaf whose writes have stopped
    /// never reaches the cadence however long it stays active. Reads
    /// meanwhile keep resetting Orleans' idle timer, so the grain never
    /// collects and the graceful-deactivation capture never runs either.
    /// Coverage then lags without bound.
    /// </para>
    /// <para>
    /// That matters beyond snapshot freshness, because the WAL GC gates on
    /// coverage: the materialiser's offset floor is a minimum over every
    /// partition of every leaf, so one leaf whose coverage is frozen holds
    /// the floor for its whole tree and the WAL cannot be trimmed by a byte
    /// while no leaf reports blocked and no GC pass fails. It is a liveness
    /// failure, not a safety one - the floor is released as soon as any
    /// driver fires - but the latency to that release is what this bound
    /// exists to cap.
    /// </para>
    /// <para>
    /// The timer that enforces this cannot keep a leaf alive:
    /// <c>GrainTimerCreationOptions.KeepAlive</c> defaults to
    /// <see langword="false"/>, so it fires only while the grain is already
    /// active, which is precisely the case the deactivation hook cannot
    /// reach. The two drivers are complementary, and together they bound
    /// coverage lag by the lesser of this interval and the collection age.
    /// </para>
    /// </summary>
    public int LeafSnapshotMaxCoverageLagSeconds { get; set; } = DefaultLeafSnapshotMaxCoverageLagSeconds;

    /// <summary>Default value for <see cref="LeafSnapshotMaxCoverageLagSeconds"/> (<c>300</c>, five minutes).</summary>
    public const int DefaultLeafSnapshotMaxCoverageLagSeconds = 300;

    /// <summary>
    /// Maximum accepted value for <see cref="LeafSnapshotMaxCoverageLagSeconds"/>
    /// (<c>86400</c>, one day). A coverage lag longer than a day is not a bound
    /// in any useful sense: the whole point of the setting is that a read-held
    /// leaf cannot hold its tree's WAL trim floor indefinitely, and a ceiling
    /// measured in days concedes that. The ceiling also keeps the per-leaf
    /// first-tick jitter comfortably inside the range its arithmetic is defined
    /// over.
    /// </summary>
    public const int MaxLeafSnapshotCoverageLagSeconds = 86_400;

    /// <summary>
    /// Interval, in seconds, at which an active leaf checks whether its WAL
    /// replay checkpoint has frozen behind appends this process acknowledged,
    /// and drives a bounded catch-up replay when it has (issue #6145). Set to
    /// <c>0</c> to check only on the
    /// <see cref="LeafSnapshotMaxCoverageLagSeconds"/> cadence.
    /// <para>
    /// A view leaf that holds no rows in a partition never advances that
    /// partition's checkpoint from its own writes, so while sibling leaves keep
    /// appending its materialiser consumer reports a growing drain lag over an
    /// otherwise quiet source. The check closes that gap within about three to
    /// five intervals. It reads only process-local append evidence, so a check
    /// that finds nothing makes no grain call and allocates nothing; appends
    /// acknowledged on another silo are still found by the full pass every
    /// <see cref="LeafSnapshotMaxCoverageLagSeconds"/>. A value at or above that
    /// bound has no effect. It shares the coverage-lag timer and adds no timer
    /// or collection per leaf.
    /// </para>
    /// </summary>
    public int LeafCheckpointStallCheckIntervalSeconds { get; set; } = DefaultLeafCheckpointStallCheckIntervalSeconds;

    /// <summary>Default value for <see cref="LeafCheckpointStallCheckIntervalSeconds"/> (<c>10</c>).</summary>
    public const int DefaultLeafCheckpointStallCheckIntervalSeconds = 10;

    /// <summary>
    /// Maximum accepted value for <see cref="LeafCheckpointStallCheckIntervalSeconds"/>
    /// (<c>86400</c>, one day, the same ceiling as
    /// <see cref="MaxLeafSnapshotCoverageLagSeconds"/>).
    /// </summary>
    public const int MaxLeafCheckpointStallCheckIntervalSeconds = 86_400;

    /// <summary>
    /// When <c>true</c> (the default), a leaf snapshot capture encodes its
    /// rows into the compact binary frame
    /// (<c>LeafSnapshotBlob.EncodedRows</c>) instead of persisting them as the
    /// legacy row object graph. The legacy shape costs a serializer property
    /// envelope plus a base64 string for every row under the default JSON
    /// grain-storage serializer, and its decode path allocates a string, a
    /// scratch buffer, and a fresh array per row; the frame carries raw value
    /// bytes and decodes straight into the entry cache.
    /// <para>
    /// This switch controls the <b>write</b> side only. Reading is always
    /// dual: a blob is decoded from whichever encoding it carries, so turning
    /// the switch off does not orphan blobs already written as frames, and
    /// turning it on does not require any migration of blobs already written
    /// as row lists - each is simply re-encoded on its next natural capture.
    /// Both directions are therefore safe to flip on a running deployment.
    /// </para>
    /// <para>
    /// Set to <c>false</c> only to pin the persisted shape to the legacy
    /// encoding, for example while a rollback to a build that predates the
    /// frame is still possible: such a build has no dual-read and would see a
    /// frame-carrying blob as an empty row set.
    /// </para>
    /// </summary>
    public bool LeafSnapshotBinaryEncodingEnabled { get; set; } = DefaultLeafSnapshotBinaryEncodingEnabled;

    /// <summary>Default value for <see cref="LeafSnapshotBinaryEncodingEnabled"/> (<c>true</c>).</summary>
    public const bool DefaultLeafSnapshotBinaryEncodingEnabled = true;

    /// <summary>
    /// When <c>true</c> (the default), a leaf that rehydrates from a binary
    /// snapshot frame brings itself online without decoding the frame, and
    /// materialises entry ranges out of it only as reads actually require them.
    /// A leaf activation therefore costs what the caller reads rather than what
    /// the leaf happens to hold: a point read seeks the frame's index table and
    /// decodes one block, and a ranged scan decodes only the blocks its range
    /// spans.
    /// <para>
    /// Nothing observable changes. The cache reports the whole snapshot's row
    /// count, footprint and live-key count from the moment it attaches, every
    /// key-addressed accessor materialises what it needs before answering, and
    /// every whole-cache walk (digest, canonical hash, capture, split)
    /// materialises the snapshot in full first - so reads, scans, digests and
    /// the canonical hash are identical either way. Snapshot coverage is
    /// likewise unaffected: it is stamped from the loaded blob's offsets, and a
    /// capture materialises every row before it writes, so a partially hydrated
    /// leaf can never claim coverage it does not hold.
    /// </para>
    /// <para>
    /// Set to <c>false</c> to restore the previous behaviour, where a rehydrate
    /// decodes every row of the snapshot into the cache up front. The switch is
    /// read once per rehydrate and touches no persisted shape, so it is safe to
    /// flip in either direction on a running deployment.
    /// </para>
    /// </summary>
    public bool LeafPartialHydrationEnabled { get; set; } = DefaultLeafPartialHydrationEnabled;

    /// <summary>Default value for <see cref="LeafPartialHydrationEnabled"/> (<c>true</c>).</summary>
    public const bool DefaultLeafPartialHydrationEnabled = true;

    /// <summary>
    /// Maximum snapshot payload, in bytes, a single leaf keeps resident while
    /// <see cref="LeafPartialHydrationEnabled"/> is on. Once a leaf's
    /// materialised rows exceed this, the least recently used hydrated ranges
    /// are evicted and re-materialised from the snapshot the next time a read
    /// needs them, so a large tree does not have to be wholly resident to be
    /// queryable.
    /// <para>
    /// Only ranges that are still byte-identical to the snapshot are ever
    /// evicted: a range that has taken a write is pinned for the rest of the
    /// activation, because re-reading it would resurrect the value the write
    /// replaced. Eviction is therefore incapable of losing a mutation, and the
    /// budget is a bound on resident footprint rather than on correctness.
    /// </para>
    /// <para>
    /// Set to <c>0</c> to leave the resident footprint unbounded, keeping
    /// on-demand hydration but never evicting. The default of 1 MiB sits well
    /// above the ordinary leaf shape, so a typical leaf hydrates on demand and
    /// never evicts, and the bound bites only on leaves materially larger than
    /// that.
    /// </para>
    /// </summary>
    public long LeafHydrationResidentBytes { get; set; } = DefaultLeafHydrationResidentBytes;

    /// <summary>Default value for <see cref="LeafHydrationResidentBytes"/> (1 MiB).</summary>
    public const long DefaultLeafHydrationResidentBytes = 1L * 1024 * 1024;

    /// <summary>
    /// Largest encoded snapshot frame, in bytes, that is persisted as a single
    /// BLOB column. A capture whose frame exceeds this is split into
    /// row-aligned segments of at most this size, each persisted in its own
    /// grain-state row, and hydration then decodes one segment at a time.
    /// <para>
    /// This bounds the <b>contiguous</b> allocation on the hydration read path,
    /// which is a different quantity from the total bytes the leaf ends up
    /// holding. The storage provider materialises a BLOB column as one
    /// contiguous array before any lattice code runs, so a snapshot large
    /// enough to need a Large Object Heap array can fail to load while the heap
    /// has ample free space - the question is the largest free contiguous
    /// segment, not the sum. That is the failure issue #2844 observed, and the
    /// admission gate it added bounds the claim without being able to bound the
    /// allocation; segmenting is what actually bounds it (issue #2914).
    /// </para>
    /// <para>
    /// The default is 4 MiB: comfortably above the Large Object Heap threshold
    /// (85 KB) so ordinary leaves are never segmented and keep the inline,
    /// lazily-attachable frame path unchanged, and far enough below the sizes
    /// at which contiguous allocation becomes unreliable on a fragmented heap
    /// that a segment read is not itself the failure. Raising it trades fewer
    /// grain rows for a larger peak contiguous allocation; lowering it does the
    /// reverse. Values below 64 KiB are clamped, since a window smaller than a
    /// few rows would multiply rows across grains for no allocation benefit.
    /// </para>
    /// </summary>
    public long LeafSnapshotSegmentBytes { get; set; } = DefaultLeafSnapshotSegmentBytes;

    /// <summary>Default value for <see cref="LeafSnapshotSegmentBytes"/> (4 MiB).</summary>
    public const long DefaultLeafSnapshotSegmentBytes = 4L * 1024 * 1024;

    /// <summary>
    /// Lower clamp for <see cref="LeafSnapshotSegmentBytes"/> (64 KiB). A
    /// configured value below this is raised to it rather than rejected, so a
    /// misconfiguration degrades to a small window instead of failing capture.
    /// </summary>
    public const long MinimumLeafSnapshotSegmentBytes = 64L * 1024;

    /// <summary>
    /// Selects the recovery strategy a leaf grain takes on genuine loss at
    /// activation time: the WAL has been trimmed past the leaf's persisted
    /// checkpoint (the first offset it still needs is gone) and no snapshot
    /// covers the gap. It is not consulted for the cost triggers - a replay gap
    /// over <see cref="MaxLeafReplayEntries"/> or a projection older than
    /// <see cref="LeafProjectionRetention"/> - which tail-replay regardless
    /// (issue #1738). Every value currently surfaces
    /// <see cref="LeafProjectionStaleException"/> on genuine loss; see
    /// <see cref="Orleans.Lattice.ProjectionRebuildPolicy"/>.
    /// </summary>
    public ProjectionRebuildPolicy ProjectionRebuildPolicy { get; set; } = ProjectionRebuildPolicy.SnapshotThenWal;

    /// <summary>
    /// When <c>true</c> (the default), every leaf mutation incrementally
    /// updates the per-leaf <c>ProjectionHash</c> and publishes a
    /// <c>ChildDigestSnapshot</c> upward so each internal node maintains
    /// a pre-folded <c>SubtreeProjectionHash</c> aggregate. The pre-folded
    /// aggregate is what makes
    /// <see cref="ILattice.GetLeafProjectionDigestAsync(int, CancellationToken)"/>
    /// cost <c>O(shardCount)</c> grain hops regardless of tree size, so it
    /// must be left enabled for any deployment that polls the digest as a
    /// cross-silo drift-detection signal.
    /// <para>
    /// Set to <c>false</c> to skip both halves of the maintenance work on
    /// every mutation - the per-entry XOR fold on the leaf <i>and</i> the
    /// cross-grain hop that updates each ancestor internal node's
    /// aggregate. The trade-off is that
    /// <see cref="ILattice.GetLeafProjectionDigestAsync(int, CancellationToken)"/>
    /// will throw <see cref="InvalidOperationException"/> on every call
    /// against the affected tree: the persisted aggregates are no longer
    /// the source of truth and recomputing them on demand would defeat the
    /// purpose of opting out.
    /// </para>
    /// <para>
    /// Appropriate when the deployment has no cross-silo drift-detection
    /// requirement (single-replica or single-cluster shapes), when an
    /// external mechanism reconciles state independently (e.g. comparing
    /// WAL offsets directly), or when profiling shows the per-mutation
    /// publish chain is on the critical path of an otherwise
    /// digest-indifferent workload. The leaf's existing
    /// <c>ProjectionHash</c> column is preserved verbatim across the
    /// toggle flip, but see the one-way-disable note below: in practice
    /// the value is only safe to re-engage if no writes have landed under
    /// the disabled setting.
    /// </para>
    /// <para>
    /// <b>Disabling is a one-way operation per tree.</b> The first mutation
    /// that lands while maintenance is disabled stamps an irreversible
    /// registry latch (<c>TreeRegistryEntry.ProjectionDigestPermanentlyDisabled</c>)
    /// on the tree's registry entry. Once stamped, the latch supersedes any
    /// later attempt to flip this option, the per-tree override, or the
    /// silo-wide default back to <c>true</c>: every subsequent activation
    /// resolves <see cref="MaintainProjectionDigest"/> as <c>false</c> and
    /// every <see cref="ILattice.GetLeafProjectionDigestAsync(int, CancellationToken)"/>
    /// call against the tree keeps throwing. The latch exists because the
    /// digest is an XOR-fold aggregate: any mutation accepted while
    /// maintenance is off permanently invalidates the persisted aggregate,
    /// and silently re-enabling maintenance would publish a known-stale
    /// digest as if it were authoritative. The only way to re-engage
    /// digest maintenance for a tree that has been latched off is to
    /// rebuild the tree (or its leaf range) from scratch under a fresh
    /// registry entry.
    /// </para>
    /// <para>
    /// Per-tree overrides are honoured via the registry entry's
    /// <c>MaintainProjectionDigest</c> column - operators can opt an
    /// individual tree out (or, while no writes have yet landed under the
    /// disabled setting, back in) without flipping the silo-wide default.
    /// System trees (those whose id begins with <c>_lattice_</c>) are
    /// always resolved as <c>false</c> regardless of configuration,
    /// because they are not replicated and have no drift-detection
    /// consumer.
    /// </para>
    /// <para>
    /// Storage and wire format are unchanged: the persisted
    /// <c>ProjectionHash</c> / <c>SubtreeProjectionHash</c> / per-child
    /// snapshot tables remain in the leaf and internal-node state schemas
    /// regardless of this setting, so trees may move freely between
    /// digest-maintaining silos and digest-quiescent silos without
    /// reformatting.
    /// </para>
    /// </summary>
    public bool MaintainProjectionDigest { get; set; } = DefaultMaintainProjectionDigest;

    /// <summary>Default value for <see cref="MaintainProjectionDigest"/> (<c>true</c>).</summary>
    public const bool DefaultMaintainProjectionDigest = true;

    /// <summary>
    /// Coalescing window (in milliseconds) for leaf-side projection-digest
    /// publishes to the parent internal node. When greater than zero, the
    /// leaf defers the cross-grain <c>OnChildDigestPublishedAsync</c> hop
    /// behind a one-shot grain timer; mutations arriving within the window
    /// share a single publish, collapsing N per-call cross-grain hops into
    /// one. The leaf's running <c>ProjectionHash</c> is persisted state and
    /// digest consumers (replication shippers, replay coordinators) tolerate
    /// staleness within the window because they re-poll periodically; the
    /// digest is not used for read consistency of point queries.
    /// <para>
    /// Defaults to <see cref="DefaultDigestCoalescingWindowMs"/> (<c>5</c>,
    /// the c2-xxviii measured sweet spot at the c2-iii operating point -
    /// a 27% drop in caller-visible <c>SetAsync</c> p50 vs the synchronous
    /// shape with no observable change to digest correctness). Set to
    /// <c>0</c> to restore the historical synchronous-publish shape if a
    /// consumer depends on the read-after-write digest invariant. The
    /// resolver forces the window to <c>0</c> when
    /// <see cref="MaintainProjectionDigest"/> is <c>false</c>.
    /// </para>
    /// </summary>
    public int DigestCoalescingWindowMs { get; set; } = DefaultDigestCoalescingWindowMs;

    /// <summary>Default value for <see cref="DigestCoalescingWindowMs"/> (<c>5</c>, c2-xxviii measured sweet spot).</summary>
    public const int DefaultDigestCoalescingWindowMs = 5;

    /// <summary>
    /// Number of WAL partitions per tree. Each partition is an independent
    /// per-shard append-only log; the foreground commit-log writer hashes
    /// the mutation key modulo this value to pick the partition. Defaults
    /// to <see cref="DefaultWalPartitions"/> (8) - the multi-partition
    /// fan-out shape. A tree pins the value in force when it is first
    /// registered (on first use, before any data is written) into the
    /// tree registry, so a later change - including a future default
    /// flip - does not affect already-registered trees.
    /// </summary>
    public int WalPartitions { get; set; } = DefaultWalPartitions;

    /// <summary>Default value for <see cref="WalPartitions"/> (8).</summary>
    public const int DefaultWalPartitions = 8;

    /// <summary>
    /// Number of shard activations the cluster-wide durable leaf-materialiser
    /// pin store is spread across, per tree. The durable pin store backs the
    /// WAL GC's restart-safe trim floor; every active leaf mirrors its
    /// per-partition checkpoint frontier into it. A single per-tree activation
    /// becomes a fan-in hotspot under a burst that activates or splits many
    /// leaves (every leaf birth and checkpoint funnels durable writes through
    /// the one grain). Re-keying the store across
    /// <see cref="WalMaterialiserPinShards"/> activations spreads that load:
    /// each <c>consumerId</c> deterministically maps to one shard, so the
    /// monotonic-max merge stays correct, and the WAL GC fans its read in
    /// across every shard and unions the result. Defaults to
    /// <see cref="DefaultWalMaterialiserPinShards"/> (8). Set to <c>1</c> to
    /// restore the historical single-activation shape. Changing this value is
    /// a durable-store migration: pins written under the previous shard count
    /// are re-seeded on the next leaf activation / checkpoint. The WAL GC reads
    /// every shard under the current count plus the legacy single-activation
    /// key, so raising the count loses no trim floor; lowering it leaves pins
    /// held by the dropped shards unread until their consumers re-pin.
    /// </summary>
    public int WalMaterialiserPinShards { get; set; } = DefaultWalMaterialiserPinShards;

    /// <summary>Default value for <see cref="WalMaterialiserPinShards"/> (8).</summary>
    public const int DefaultWalMaterialiserPinShards = 8;

    /// <summary>
    /// Maximum time a durable leaf-materialiser pin shard may shed coalescible
    /// reports <b>continuously</b> before one is forced through. <c>null</c>
    /// (the default) leaves the bound disarmed and preserves the historical
    /// issue #2012 behaviour exactly.
    /// <para>
    /// The shed window of issue #2012 was designed as a short, self-tuning
    /// hold-off proportional to the cost of the write that opened it - not a
    /// latch. Nothing bounded how often it could be re-opened, and the
    /// non-sheddable write paths (the birth block-pin seed and the retention
    /// flush) record their own duration into the same per-shard gate they are
    /// themselves exempt from. Under sustained leaf-activation churn on a large
    /// tree, those exempt writes can hold a window open indefinitely and starve
    /// the only path that restamps materialiser coverage, so the durable pin
    /// stops advancing while the checkpoint it tracks moves on and the retained
    /// WAL grows without bound (issue #3310).
    /// </para>
    /// <para>
    /// Setting a ceiling bounds that: once a shard has shed continuously for
    /// this long, the next report is issued regardless of the window and
    /// <see cref="LatticeMetrics.MaterialiserPinShedForced"/> records it. The
    /// run then restarts, so the cost is at most one enqueued write per ceiling
    /// period per shard and the #2012 shedding continues to dominate. Pin
    /// staleness - and therefore retained WAL - is bounded by the ceiling
    /// instead of being unbounded.
    /// </para>
    /// <para>
    /// <b>Arming this cannot lose data.</b> Forcing a report publishes more
    /// durability evidence, never less, and the offset it carries was already
    /// clamped to <c>min(checkpoint, durable snapshot coverage)</c> inside the
    /// leaf before the reporter saw it, so no value this seam can emit exceeds
    /// proven durable coverage. The real cost of arming it too aggressively is
    /// the issue #2012 failure itself - re-saturating the pin grain's
    /// non-reentrancy queue - which is why the default is disarmed and why a
    /// ceiling should be set in units of minutes, not milliseconds.
    /// </para>
    /// <para>
    /// Leaving this <c>null</c> does not make a stall invisible:
    /// <see cref="LatticeMetrics.MaterialiserPinShedStallSeconds"/> reports the
    /// age of every shard's current shed run either way. Disarmed means
    /// "unbounded but observed", never "unobserved".
    /// </para>
    /// </summary>
    public TimeSpan? WalMaterialiserPinShedCeiling { get; set; }

    /// <summary>
    /// Number of independently-persisted durable state slots ("buckets") each
    /// leaf-materialiser pin shard splits its pin map across.
    /// <para>
    /// Orleans persists grain state as one whole blob, so a shard holding
    /// <c>N</c> consumers rewrites all <c>N</c> pins to advance any single one.
    /// On a large tree that is megabytes per write and is the write
    /// amplification behind issue #2012: the write outruns the coalescing
    /// window, the shard's non-reentrancy queue grows without bound, callers
    /// time out, and the durable retention floor stops advancing so the WAL
    /// cannot be trimmed. Splitting the map across buckets makes a write
    /// <c>O(N / buckets)</c> instead of <c>O(N)</c>, because only the bucket
    /// holding the advancing consumer is rewritten.
    /// </para>
    /// <para>
    /// This is the write dimension, and it is deliberately orthogonal to
    /// <see cref="WalMaterialiserPinShards"/>, which is the <i>read</i>
    /// dimension: raising the shard count also shrinks each blob, but it widens
    /// the WAL GC's per-pass grain fan-in by the same factor, because the GC
    /// must read every shard to reconstruct the floor. Buckets shrink the blob
    /// without touching that fan-in - one activation still answers for the whole
    /// shard, unioning its buckets in memory - so the two can be tuned
    /// independently.
    /// </para>
    /// <para>
    /// The configured value is a <b>floor</b>, not the layout. A shard widens
    /// itself above it by powers of two (up to 1,024 slots) whenever a slot's
    /// estimated serialised size would exceed a 64 KiB budget, and records the
    /// width it chose in bucket zero, so the durable pin store stays under a
    /// storage provider's entity limit (983,040 bytes for Azure Table) on a
    /// large tree at default options (issue #3576). A failing write backs off
    /// instead of retrying on every flush tick, and a single coalesced flush
    /// rewrites a bounded number of slots.
    /// </para>
    /// <para>
    /// Defaults to <see cref="DefaultWalMaterialiserPinBuckets"/> (1), which
    /// persists to byte-for-byte the same single
    /// <c>wal-materialiser-pins</c> slot as every build before bucketing
    /// existed while the shard is small enough to fit one slot's budget.
    /// Raising the count is self-healing and needs no
    /// migration step: an activation reads the legacy slot alongside its
    /// buckets and merges it, so pins written under the previous layout keep
    /// counting toward the trim floor and are re-persisted into their bucket on
    /// the next advance. Lowering it again is equally safe for the same reason;
    /// an activation consolidates to the narrower layout only while each slot
    /// still fits half the budget. Raise it only to start a shard at a wider
    /// layout than it would reach on its own.
    /// </para>
    /// <para>
    /// Once every bucket holding the legacy slot's pins has been written, the
    /// legacy slot is emptied, so a consumer removed after a split is not
    /// resurrected from it. A build that predates the split therefore finds no
    /// pins at a bucket count of 1: during a rolling upgrade, or a rollback,
    /// run the older silos at a bucket count of at least 2 (ideally the width
    /// recorded in bucket zero), or drain them first.
    /// </para>
    /// </summary>
    public int WalMaterialiserPinBuckets { get; set; } = DefaultWalMaterialiserPinBuckets;

    /// <summary>Default value for <see cref="WalMaterialiserPinBuckets"/> (1, the pre-bucketing layout).</summary>
    public const int DefaultWalMaterialiserPinBuckets = 1;

    /// <summary>
    /// Coalescing window, in milliseconds, for durable writes to the
    /// leaf-materialiser pin store. A non-birth pin report (the per-checkpoint
    /// frontier mirror) advances the in-memory pin immediately and schedules a
    /// single <c>WriteStateAsync</c> at most once per window, so a burst of
    /// reports from many leaves collapses to one durable write per shard per
    /// window instead of one write per report. The in-memory snapshot the WAL
    /// GC reads is always current; only the durable restart-backstop is
    /// debounced, and a durable pin that lags the in-memory frontier only ever
    /// retains more WAL (always GC-safe). Birth "block" pin seeds bypass the
    /// window and write through durably, preserving the crash-safety guarantee
    /// that a new leaf's pin is durable before its data becomes reachable.
    /// Defaults to <see cref="DefaultWalMaterialiserPinFlushIntervalMs"/>
    /// (250 ms). Set to <c>0</c> to disable coalescing (every advancing report
    /// persists synchronously, matching the historical shape).
    /// </summary>
    public int WalMaterialiserPinFlushIntervalMs { get; set; } = DefaultWalMaterialiserPinFlushIntervalMs;

    /// <summary>Default value for <see cref="WalMaterialiserPinFlushIntervalMs"/> (250 ms).</summary>
    public const int DefaultWalMaterialiserPinFlushIntervalMs = 250;

    /// <summary>
    /// Maximum number of leaf-materialiser WAL replays a single silo runs
    /// concurrently. The activation hook
    /// (<see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState"/> projection rebuild) replays the WAL
    /// tail to bring a cold leaf online; under a burst that activates or splits
    /// many leaves at once, an unbounded fan-out of those replays can saturate
    /// every silo thread and starve the foreground request path (the wedge
    /// reproduced in issue #1030). A per-silo semaphore caps how many leaf
    /// replays run at once so a reactivation storm degrades into a queue rather
    /// than a thread-pool stampede; replays release the permit as soon as the
    /// tail is drained. Defaults to
    /// <see cref="AutoWalMaterialiserMaxConcurrentReplays"/> (<c>-1</c>,
    /// issue #5957), which resolves when the gate is sized: to
    /// <see cref="RemoteWalMaterialiserMaxConcurrentReplays"/> (<c>32</c>,
    /// issue #5877) when the silo's registered
    /// <see cref="IWalStorageProvider"/> reports
    /// <see cref="IWalStorageProvider.IsRemote"/>, and otherwise to the
    /// CPU-derived ceiling described under <c>0</c> below. A cold replay against
    /// a remote WAL store spends most of its hold waiting on storage round trips
    /// rather than CPU, so a ceiling sized from the CPU grant left a
    /// cold-restarting silo replaying a handful of leaves at a time while
    /// thousands queued. Against a local store (in-memory, file) a replay is
    /// CPU-bound, and 32 of them on a small host starve foreground grain turns
    /// (issue #5957), so a local store keeps the CPU-derived ceiling. The Azure
    /// Table provider reports remote even against a co-located Azurite emulator;
    /// such a host should set <c>0</c>. The remote ceiling is paired with
    /// <see cref="WalReplayServiceRateControllerEnabled"/>, on by default, which
    /// walks the ceiling down when storage throttles or slows and back up when
    /// it recovers, never above the resolved value. Its latency signal is replay slice-read latency including in-process queueing, so on a CPU-bound host it walks the ceiling down toward the CPU knee. Set to <c>0</c> for the CPU-derived
    /// ceiling whatever the store: the lesser of <see cref="Environment.ProcessorCount"/> and the
    /// CPU grant the container's cgroup actually enforces, so a host that raises
    /// <c>DOTNET_PROCESSOR_COUNT</c> above its quota cannot oversubscribe this
    /// path (issue #2816). An unreadable or unlimited quota is treated as
    /// unknown and imposes no constraint. Any explicit positive value pins the
    /// ceiling and always wins. The admission queue depth is a multiple of the
    /// resolved ceiling (<see cref="WalReplayPermitQueueDepthPerPermit"/>), so a
    /// remote-sized ceiling on a small host also deepens the queue.
    /// <para>
    /// The derived value is an initial guess sized from CPU. When replays are
    /// bound on the grain store instead, which serialises its writes, more
    /// permits do not finish more replays per second: they lengthen every hold,
    /// and a long hold is what makes the replay admission gate refuse work.
    /// Tune this to the store's write parallelism on such a deployment. Read
    /// <c>orleans.lattice.wal.replay.permit_hold</c> against the service rate on
    /// <c>orleans.lattice.wal.replay.permits_served</c>: if the hold time grows
    /// with this ceiling while the service rate does not, lower it (issue
    /// #3921).
    /// </para>
    /// </summary>
    public int WalMaterialiserMaxConcurrentReplays { get; set; } = DefaultWalMaterialiserMaxConcurrentReplays;

    /// <summary>
    /// Default value for <see cref="WalMaterialiserMaxConcurrentReplays"/>:
    /// <see cref="AutoWalMaterialiserMaxConcurrentReplays"/>, which resolves to
    /// <see cref="RemoteWalMaterialiserMaxConcurrentReplays"/> on a remote WAL
    /// store and to the CPU-derived ceiling otherwise (issue #5957).
    /// </summary>
    public const int DefaultWalMaterialiserMaxConcurrentReplays = AutoWalMaterialiserMaxConcurrentReplays;

    /// <summary>
    /// The <see cref="WalMaterialiserMaxConcurrentReplays"/> sentinel (<c>-1</c>)
    /// that sizes the replay gate by the WAL store: the remote ceiling when the
    /// registered <see cref="IWalStorageProvider"/> reports
    /// <see cref="IWalStorageProvider.IsRemote"/>, otherwise the CPU-derived
    /// ceiling (issue #5957).
    /// </summary>
    public const int AutoWalMaterialiserMaxConcurrentReplays = -1;

    /// <summary>
    /// The replay ceiling an auto-sized gate takes on a remote WAL store
    /// (<c>32</c>, issue #5877).
    /// </summary>
    public const int RemoteWalMaterialiserMaxConcurrentReplays = 32;

    /// <summary>
    /// Estimated bytes of WAL pages the per-partition replay coordinators of
    /// one silo may hold, so that every leaf replaying a partition is served
    /// from one storage read of each page rather than reading it again itself
    /// (issue #5896). Defaults to <see cref="AutoWalReplayPageRingBytes"/>
    /// (<c>-1</c>, issue #5877): the cached pages of every coordinator of the
    /// silo are charged to the same byte budget that bounds resident leaves (a
    /// quarter of the heap limit), and are always evicted before any leaf is
    /// shed; when no heap limit can be read, they are capped at
    /// <see cref="UnboundedHeapWalReplayPageRingBytes"/> (64 MiB). Of those, pages
    /// no queued or reading leaf still needs are kept only up to 16 MiB silo-wide
    /// (issue #6150), the pages of partitions replayed in the last 5 seconds
    /// trimmed last, allowed up to 8 MiB more, and each partition keeping the head of its log, so
    /// replays outside a cold-restart wave do not leave the heap
    /// holding their pages. A positive
    /// value caps them further, and replaces the 16 MiB bound. Eviction chooses across every partition: first
    /// pages no queued or reading leaf still needs, then the pages needed
    /// latest, so a cold restart that replays in waves keeps the head of the log
    /// each new wave reads first. A replay in flight additionally holds the page
    /// it is reading, bounded by <see cref="WalReplaySliceBudget"/>. Set to
    /// <c>0</c> to disable the cache, every replay then reading storage itself.
    /// The setting is silo-wide: it is read from the silo's global options, so
    /// a per-tree override has no effect.
    /// <para>
    /// A cached page is served only while its WAL partition is at the durable
    /// incarnation it was read at, checked in memory on every serve, so a purge
    /// and a recreate of the same tree id never serve the purged log. A WAL
    /// wiped out of band, behind the library's back, is not detected: restart
    /// the silo or set this to <c>0</c> before wiping one.
    /// </para>
    /// </summary>
    public long WalReplayPageRingBytes { get; set; } = DefaultWalReplayPageRingBytes;

    /// <summary>Default value for <see cref="WalReplayPageRingBytes"/>: <see cref="AutoWalReplayPageRingBytes"/>.</summary>
    public const long DefaultWalReplayPageRingBytes = AutoWalReplayPageRingBytes;

    /// <summary>
    /// The <see cref="WalReplayPageRingBytes"/> sentinel (<c>-1</c>) that leaves
    /// the replay page cache to the silo's resident working-set budget (issue
    /// #5877).
    /// </summary>
    public const long AutoWalReplayPageRingBytes = -1;

    /// <summary>
    /// The cap an auto-sized replay page cache takes when no heap limit can be
    /// read (64 MiB, issue #5877).
    /// </summary>
    public const long UnboundedHeapWalReplayPageRingBytes = 64L * 1024 * 1024;

    /// <summary>
    /// Enables process-wide adaptation of replay concurrency beneath the
    /// configured ceiling: service-rate probing and storage-pressure stepping
    /// (issues #3933 and #5877). Defaults to <see langword="true"/>. Set to
    /// <see langword="false"/> for a fixed ceiling, for example on an in-memory
    /// or local store that has nothing to throttle. Set globally before the
    /// first replay sizes the gate; like the ceiling, this setting is latched on
    /// first use.
    /// </summary>
    /// <remarks>
    /// One-permit probes compare completed holds over saturated windows of at
    /// least 30 seconds and eight completions, after all holds admitted before
    /// each change have completed. A reduction is kept only if measured service rate
    /// does not fall. Recovery probes detect improved storage parallelism.
    /// Memory backpressure has a separate ledger and always takes precedence.
    /// The combined floor is one; the configured ceiling is never exceeded.
    /// Heterogeneous replay costs and changing workloads can bias comparisons.
    /// The storage-pressure half withholds a quarter of the circulating permits
    /// when storage throttles or replay slice-read p99 doubles over its
    /// baseline, returns one per three clean windows, and returns them all after
    /// a quiet spell.
    /// </remarks>
    public bool WalReplayServiceRateControllerEnabled { get; set; } = true;

    /// <summary>
    /// How many activations may be <b>queued</b> for a WAL replay permit, per
    /// permit still in circulation. The admitted-waiter bound is this figure
    /// multiplied by the resolved ceiling less withheld permits (at least one),
    /// so it scales with the deployment's own CPU grant and needs no retuning between a 2-vCPU box and a 64-vCPU
    /// one. Defaults to
    /// <see cref="DefaultWalReplayPermitQueueDepthPerPermit"/> (4). Set to
    /// <c>0</c> to admit an unbounded queue, which is the historical shape.
    /// <para>
    /// <b>Why a queue needs a bound at all (issue #3284).</b> The gate bounds
    /// how many replays run at once; nothing bounded how many activations could
    /// line up behind it. A measured 87 waiters against a ceiling of 6 is not a
    /// queue but a backlog: every one of those activations was going to exhaust
    /// its request deadline before reaching the head, and each expiry enqueued a
    /// replacement, so the queue length was self-sustaining. Refusing admission
    /// converts that into fast, attributable back-pressure
    /// (<see cref="LatticeSaturatedException"/>) which the caller retries after
    /// a backoff rather than a silent wait that cannot succeed.
    /// </para>
    /// <para>
    /// <b>Derived from local circulating capacity.</b> Silo
    /// count is deliberately <i>not</i> an input: the gate is a process-wide
    /// static, so scaling out adds pools rather than dividing one, and scaling
    /// this bound by cluster size would shrink aggregate replay capacity exactly
    /// as capacity was being added. The resources the gate protects - CPU at
    /// sizing time, the local managed heap at runtime - are strictly local, so
    /// there is no cluster-wide term for it to be adaptive to.
    /// </para>
    /// <para>
    /// Depth alone cannot refuse healthy fan-out (issue #3290). A fresh smoothed
    /// wait reaching <see cref="WalReplayPermitMaxQueueWait"/> refuses a non-empty
    /// queue even below this depth bound (issue #4071); the no-progress arm still
    /// requires the depth bound. Raising this number cannot cure slow waits.
    /// </para>
    /// </summary>
    public int WalReplayPermitQueueDepthPerPermit { get; set; } =
        DefaultWalReplayPermitQueueDepthPerPermit;

    /// <summary>
    /// Default value for <see cref="WalReplayPermitQueueDepthPerPermit"/> (4).
    /// <para>
    /// Four deep is a queue a waiter can plausibly clear inside an Orleans
    /// request deadline at any realistic per-replay service time, and it leaves
    /// the gate fully saturated for as long as work exists - the bound refuses
    /// only waiters that were not going to be served in time anyway.
    /// </para>
    /// </summary>
    public const int DefaultWalReplayPermitQueueDepthPerPermit = 4;

    /// <summary>
    /// The longest smoothed WAL replay permit queue wait treated as healthy.
    /// Defaults to <see cref="DefaultWalReplayPermitMaxQueueWait"/> (5 seconds).
    /// Set to <see cref="TimeSpan.Zero"/> to disable time-based admission refusals.
    /// <para>
    /// <b>This is the demand-side half, and it is load-bearing (issue #3290).</b>
    /// <see cref="WalReplayPermitQueueDepthPerPermit"/> multiplies a supply-side
    /// ceiling by a dimensionless constant, so the bound it produces carries
    /// neither an arrival term nor a latency term while the queue it guards is
    /// filled entirely by cluster-wide fan-out that contains no CPU term. The
    /// consequence was measured: the same healthy fan-out peaked at 31 waiters
    /// against a bound of 64 on a 16-processor host and at 40 against a bound of
    /// 16 on a 4-processor one, so an ordinary activation was admitted on the
    /// large host and refused on the small one. The bound was anti-correlated
    /// with need, loosest where the silo copes and tightest where it does not.
    /// </para>
    /// <para>
    /// A fresh smoothed wait at or above this threshold refuses a non-empty queue
    /// independently of its depth (issue #4071). No progress for this long still
    /// requires the depth bound, so an idle interval cannot refuse a fresh burst.
    /// Stale means expire after this interval. Setting
    /// <see cref="WalReplayPermitQueueDepthPerPermit"/> to zero disables both arms.
    /// </para>
    /// </summary>
    public TimeSpan WalReplayPermitMaxQueueWait { get; set; } =
        DefaultWalReplayPermitMaxQueueWait;

    /// <summary>
    /// Default value for <see cref="WalReplayPermitMaxQueueWait"/> (5 seconds).
    /// <para>
    /// Chosen to sit well clear of <b>both</b> measured regimes rather than
    /// between them, because a threshold that separates two populations by two
    /// orders of magnitude does not need to be precise to be right. The healthy
    /// regime of issue #3290 drained 40 queued waiters inside a test that
    /// completed in 111 ms, so its waits are sub-second. The pathological regime
    /// of issue #3284 was 87 waiters against a ceiling of 6 that were exhausting
    /// an Orleans request deadline in the queue, so its waits are tens of
    /// seconds. Five seconds is roughly an order of magnitude above the first
    /// and comfortably below the second, and it stays under the 30-second
    /// Orleans default response timeout with enough margin for the replay itself
    /// and the remainder of the call.
    /// </para>
    /// </summary>
    public static readonly TimeSpan DefaultWalReplayPermitMaxQueueWait = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Maximum number of WAL records the activation-time leaf replay applies in
    /// one scheduler turn before yielding cooperatively
    /// (<c>await Task.Yield()</c>). A long-tailed WAL would otherwise let a
    /// single leaf replay monopolise its activation turn, blocking the silo
    /// scheduler from interleaving other ready work (foreground reads, health
    /// probes) for the full duration of the replay. Bounding the per-turn record
    /// count keeps a large replay cooperative so the silo stays responsive while
    /// it drains. Defaults to
    /// <see cref="DefaultWalReplayMaxRecordsPerTurn"/> (256). Set to <c>0</c> to
    /// disable the cooperative yield (replay runs to completion without
    /// voluntarily yielding, the historical shape).
    /// </summary>
    public int WalReplayMaxRecordsPerTurn { get; set; } = DefaultWalReplayMaxRecordsPerTurn;

    /// <summary>Default value for <see cref="WalReplayMaxRecordsPerTurn"/> (256).</summary>
    public const int DefaultWalReplayMaxRecordsPerTurn = 256;

    /// <summary>
    /// Number of WAL entries a single activation-time replay requests per
    /// commit-log slice read, and the width it widens back towards after a
    /// memory-pressure narrowing. Defaults to
    /// <see cref="DefaultWalReplaySliceBudget"/> (256).
    /// <para>
    /// <b>This is the second of the two factors that set peak replay memory,
    /// and until now it was the only one that could not be configured (issue
    /// #2898).</b> Peak draw is the <i>product</i> of how many replays run at
    /// once and how much each one buffers. The first factor is
    /// <see cref="WalMaterialiserMaxConcurrentReplays"/>; this is the second.
    /// Lowering it trades round trips for a smaller resident slice on a host
    /// that cannot afford the default width.
    /// </para>
    /// <para>
    /// <b>Distinct from <see cref="WalReplayMaxRecordsPerTurn"/>, which is
    /// easily confused with it.</b> That option bounds how many records a
    /// replay applies <i>within</i> one scheduler turn before yielding
    /// cooperatively, and so governs silo responsiveness. This one bounds how
    /// many entries a single cross-RPC slice read <i>returns</i>, and so
    /// governs allocation. They default to the same number and mean different
    /// things; changing one does not change the other.
    /// </para>
    /// <para>
    /// The value is the <i>starting</i> width, not a floor. A read refused for
    /// memory pressure is retried at a quarter of the current width, floored at
    /// a single entry, and widens back towards this value on success - so
    /// configuring it lowers the ceiling the replay works down from rather than
    /// disabling the adaptation. A width of one is the narrowest legal read,
    /// which is why zero is rejected: it would request nothing and the replay
    /// could never advance.
    /// </para>
    /// </summary>
    public int WalReplaySliceBudget { get; set; } = DefaultWalReplaySliceBudget;

    /// <summary>
    /// Default value for <see cref="WalReplaySliceBudget"/> (256).
    /// <para>
    /// This constant is the <b>single</b> declaration of the per-replay slice
    /// width in the library. The internal reader that owns the narrow-and-retry
    /// mechanism binds its own default to this field rather than repeating the
    /// literal, so the two cannot drift apart by construction rather than by a
    /// test that compares them - and a comparison of values is precisely the
    /// detector that failed between issues #2742 and #2899, when three sites
    /// held the same number while their behaviour had diverged.
    /// </para>
    /// </summary>
    public const int DefaultWalReplaySliceBudget = 256;

    /// <summary>
    /// Maximum number of entries the WAL grain will batch into a single
    /// storage flush. Defaults to <see cref="DefaultWalMaxBatchEntries"/>
    /// (100). Lower values reduce flush latency at the cost of throughput.
    /// </summary>
    public int WalMaxBatchEntries { get; set; } = DefaultWalMaxBatchEntries;

    /// <summary>Default value for <see cref="WalMaxBatchEntries"/> (100).</summary>
    public const int DefaultWalMaxBatchEntries = 100;

    /// <summary>
    /// Maximum byte budget the WAL grain will accumulate into a single
    /// storage flush. Defaults to <see cref="DefaultWalMaxBatchBytes"/>
    /// (4 MiB). Reached whichever-first with <see cref="WalMaxBatchEntries"/>.
    /// <para>
    /// Measured against the <i>exact</i> serialised size of each
    /// captured <see cref="WalRecord"/> under the WAL grain's wire
    /// format - the per-entry encoder
    /// (<c>IWalRecordEncoder</c>) walks every field of the record
    /// through the same Orleans-binary codec that the storage
    /// provider will see, and the bytes it produces are handed
    /// straight to <see cref="IWalStorageProvider.AppendEncodedBatchAsync"/>
    /// on flush so the grain pays exactly one encode per append.
    /// Earlier releases approximated the per-entry cost with
    /// <c>key.Length * 2 + value.Length + 128</c>, which under-counted
    /// records carrying a populated
    /// <see cref="WalRecord.VectorClock"/> and over-counted small-key
    /// records with no vector clock. The budget is now an exact ceiling
    /// for any flush of more than one record, suitable for sizing against
    /// the Azure Table Storage 4 MB transactional-batch limit which has
    /// zero tolerance for under-counts. It does not bound a single record:
    /// a record larger than the whole budget is not refused but flushed on
    /// its own, so that one-record flush exceeds the budget.
    /// </para>
    /// </summary>
    public long WalMaxBatchBytes { get; set; } = DefaultWalMaxBatchBytes;

    /// <summary>Default value for <see cref="WalMaxBatchBytes"/> (4 MiB).</summary>
    public const long DefaultWalMaxBatchBytes = 4L * 1024 * 1024;

    /// <summary>
    /// Maximum number of in-flight + pending batches the per-partition WAL
    /// grain will hold before applying back-pressure to new
    /// <c>Append</c> callers. The grain serialises offset assignment
    /// under the grain turn but lets each batch's
    /// <see cref="IWalStorageProvider.AppendBatchAsync"/> call proceed
    /// independently, so up to this many batches can be "in the system"
    /// at once. New appends beyond the cap await the oldest in-flight
    /// flush before being enqueued; this provides natural back-pressure
    /// under sustained burst load without changing the dense-offset
    /// invariant. Defaults to <see cref="DefaultWalMaxPendingBatches"/>
    /// (16) - the measured Azure Tables Standard sweet spot at 4,000
    /// keys/s offered load on a 4-vCPU host (Standard_D4as_v5 in
    /// westus3, June 2026 measurement). The previous default was 8;
    /// the lift to 16 recorded a +57% increase in steady-state silo
    /// throughput at the 4k:5 rung with no reliability regression. Set
    /// to <c>1</c> for the historical single-in-flight shape (strict
    /// ordering against the provider; no pipeline depth).
    /// <para>
    /// <b>Storage-account ceiling.</b> Raising the cap above 16 in
    /// combination with a matching producer-side dispatch knob can
    /// saturate the Azure Tables storage account: the sustained
    /// per-account throughput threshold (~2,500 transactions/sec on
    /// Standard SKU) collapses under <c>WalPartitions * cap</c>
    /// concurrent flushes, surfaces as <c>429</c> throttling with
    /// <c>Retry-After</c> back-off, and lifts per-flush wall time from
    /// ~50 ms to several seconds. The 16 default at the canonical
    /// <c>WalPartitions = 8</c> caches 128 concurrent flushes against
    /// a single storage account, which is at the edge of the per-
    /// account budget. If you need more headroom, add named WAL storage
    /// providers and pin partitions to them before increasing
    /// <see cref="WalPartitions"/>; more partitions alone do not spread
    /// writes across storage accounts. Raising the cap above
    /// what the storage provider can usefully serve in parallel
    /// degrades latency without improving throughput.
    /// </para>
    /// <para>
    /// Must be at least <c>1</c>; the registered options validator
    /// rejects non-positive values at first-resolve time.
    /// </para>
    /// </summary>
    public int WalMaxPendingBatches { get; set; } = DefaultWalMaxPendingBatches;

    /// <summary>Default value for <see cref="WalMaxPendingBatches"/> (16, measured Azure Tables Standard sweet spot on Standard_D4as_v5).</summary>
    public const int DefaultWalMaxPendingBatches = 16;

    /// <summary>
    /// In-flight depth at or above which a per-partition WAL append stops
    /// opening a flush of its own and instead coalesces into the pending
    /// batch, to be drained by the follow-on kick that fires when an
    /// existing flush settles ("group commit").
    /// </summary>
    /// <remarks>
    /// <para>
    /// A <c>SetManyAsync</c> fans out over shards and then over each
    /// shard's WAL partitions, so a batch arrives at any one
    /// <c>WalShardGrain</c> already divided down to a handful of entries
    /// (4096 keys over 64 shards over 16 partitions is four). Because a
    /// batch's final entry always kicks a flush - the latency-floor
    /// guarantee that a lone entry must not wait for a future cutover -
    /// each of those tiny slices pays a full provider round trip of its
    /// own, and offering more load buys more concurrent small appends
    /// rather than fuller ones. Append cost therefore never amortises
    /// with load.
    /// </para>
    /// <para>
    /// Setting this to <c>N &gt;= 1</c> suppresses that final-entry kick
    /// once <c>N</c> flushes are already in flight, so arrivals
    /// accumulate into the pending batch while the provider is busy and
    /// settle as one larger append. Latency is not at risk: suppression
    /// can only engage while at least one flush is outstanding, and the
    /// completion path already kicks a follow-on flush whenever a
    /// pending batch is waiting and the chain has spare capacity. The
    /// accumulated batch stays bounded by
    /// <see cref="WalMaxBatchEntries"/> and
    /// <see cref="WalMaxBatchBytes"/>.
    /// </para>
    /// <para>
    /// This is enabled by default because the deployments that suffer
    /// the pathology are precisely those that would never think to opt
    /// in. It is safe to enable by default because it never delays an
    /// arrival at a quiet partition: with no flush in flight the
    /// final-entry kick is unconditional exactly as before, so a lone
    /// write still opens its own flush at once. Nothing about ordering,
    /// durability, or offset assignment changes - coalescing only alters
    /// how many entries share one flush window.
    /// </para>
    /// <para>
    /// The default of <c>1</c> is group commit: an arrival behind an
    /// outstanding flush joins the next one rather than paying a round
    /// trip of its own. It does not cap pipeline depth for full batches,
    /// since a batch that reaches <see cref="WalMaxBatchEntries"/> or
    /// <see cref="WalMaxBatchBytes"/> opens its flush regardless of this
    /// threshold, up to <see cref="WalMaxPendingBatches"/>. Raising it lets
    /// partially filled batches pipeline as well, which on the multi-silo
    /// rig (issue #6896) cost throughput for every write workload
    /// measured: against the previous default of <c>4</c>, a threshold of
    /// <c>1</c> raised 64-key atomic saga throughput by about 30% and
    /// cross-tree saga throughput by about 35%, with batched writes no
    /// worse.
    /// </para>
    /// <para>
    /// Set to <c>0</c> to disable coalescing entirely and restore the
    /// historical unconditional final-entry kick.
    /// </para>
    /// </remarks>
    public int WalAppendCoalescingInFlightThreshold { get; set; } = DefaultWalAppendCoalescingInFlightThreshold;

    /// <summary>Default value for <see cref="WalAppendCoalescingInFlightThreshold"/> (<c>1</c>): an arrival behind any outstanding flush coalesces into the next one, while a partition with nothing in flight still flushes at once and full batches still pipeline up to <see cref="WalMaxPendingBatches"/>. Was <c>4</c> before issue #6896 measured it. <c>0</c> disables.</summary>
    public const int DefaultWalAppendCoalescingInFlightThreshold = 1;

    /// <summary>
    /// When <c>true</c> (the default), every single-entry WAL append - a
    /// point append on the internal commit-log writer as well
    /// as a bulk append carrying exactly one entry - is dispatched through the
    /// interleaving batched grain method rather than the exclusive-turn
    /// per-entry overload.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Point appends are the leaf point-write path (<c>SetAsync</c>,
    /// <c>DeleteAsync</c> and their conditional forms), CRDT merge apply,
    /// pending-transaction staging, and inline saga terminal records. Before
    /// issue #812 they always took the exclusive-turn overload, whatever this
    /// option said, so a partition admitted one point append per provider
    /// round trip: batch occupancy pinned at one entry, the pending queue
    /// never grew past one, and caller-visible latency equalled the provider
    /// duration. On a two-silo set-point run that capped throughput at
    /// roughly <see cref="WalPartitions"/> divided by the provider round
    /// trip; raising the shard count had no effect, while raising the
    /// partition count lifted it to the offered rate. Routing point appends
    /// through the batched method lets <see cref="WalMaxPendingBatches"/>
    /// pipelining and <see cref="WalAppendCoalescingInFlightThreshold"/>
    /// coalescing engage for them.
    /// </para>
    /// <para>
    /// A bulk append of one entry historically collapsed onto the singular
    /// per-entry grain overload to match its per-call allocation cost. That
    /// overload takes an <b>exclusive</b> grain turn, and an Orleans
    /// activation stays busy across awaits, so the WAL shard is held for the
    /// whole provider round trip. Under a wide fan-out whose per-leaf slices
    /// are one entry each - the dominant shape when keys are uniformly
    /// distributed - every append therefore serialises against every other
    /// append on the same partition. Concurrency collapses to one, batch
    /// occupancy pins at a single entry, and
    /// <see cref="WalAppendCoalescingInFlightThreshold"/> can never be
    /// reached, because reaching it requires the concurrency that the
    /// exclusive turn has already removed.
    /// </para>
    /// <para>
    /// Routing that case onto the batched method is safe by construction:
    /// offset assignment, pending-list mutation, and in-flight cap
    /// enforcement are serialised by the shard's internal state gate rather
    /// than by turn exclusivity. Ordering, durability, and offset density are
    /// unchanged, and a single-entry append becomes semantically identical to
    /// a bulk append of two. The batched method runs the same origin, move
    /// fence, sticky-failure, and quiesce checks as the per-entry overload,
    /// and every point-append caller awaits its append before issuing the
    /// next, so none relied on turn exclusivity for ordering.
    /// </para>
    /// <para>
    /// The exclusive turn conferred no read guarantee that is being given up.
    /// Orleans interleaves only at <c>await</c> boundaries, and the two
    /// in-memory shard readers - <c>GetNextSequenceAsync</c> and
    /// <c>GetEntryCountAsync</c> - contain no <c>await</c> at all, so they
    /// have no yield point to interleave at and their single <c>long</c> read
    /// cannot be torn regardless of what else is queued.
    /// <c>GetResumeFloorAsync</c> does await, but it reads only persisted
    /// offsets through the storage provider, never the in-memory allocator, so
    /// an interleaved append cannot change its answer. Separately, a caller reading two of those values makes
    /// two <i>separate</i> grain calls, and turn exclusivity never made
    /// separate calls atomic: the activation drains queued appends between
    /// them either way.
    /// </para>
    /// <para>
    /// Set to <c>false</c> to restore the historical exclusive-turn dispatch.
    /// This exists as an escape hatch and as the control arm for throughput
    /// A/B measurement; it is not a safety switch. The
    /// <c>orleans.lattice.wal.append.turn_wait</c> and
    /// <c>orleans.lattice.wal.append.queue_depth</c> histograms are recorded
    /// only by the per-entry overload, so with this option on they no longer
    /// observe single-entry appends; the writer-side dispatch histograms and
    /// the flush batch-occupancy histogram still do.
    /// </para>
    /// </remarks>
    public bool WalBatchedSingleEntryAppends { get; set; } = DefaultWalBatchedSingleEntryAppends;

    /// <summary>Default value for <see cref="WalBatchedSingleEntryAppends"/> (<c>true</c>). A single-entry append must not hold a WAL partition exclusively for a whole provider round trip: point writes are single-entry by construction, and the wide-fan-out shape that dominates batched writes produces one-entry slices almost exclusively, so either path would otherwise cap a partition at one append per round trip (#812).</summary>
    public const bool DefaultWalBatchedSingleEntryAppends = true;

    /// <summary>
    /// Gets or sets whether a silo's concurrent batch dispatches to one WAL
    /// partition share one admission slot and one grain call when the
    /// partition's slots are all in use, instead of each waiting for a slot of
    /// its own. Default <see langword="true"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A batch write is split by key into one dispatch per WAL partition, and
    /// it does so once per leaf it touches. As a tree grows, a batch reaches
    /// more leaves and each leaf's share of a partition shrinks, so a silo
    /// sends many small dispatches - two to four entries each on a 64-shard
    /// tree at multi-silo scale. Each one used to take one of the partition's
    /// <see cref="WalMaxPendingBatches"/> writer slots for a whole grain round
    /// trip, so the slots, not the storage, bounded how many entries reached
    /// the partition. The partition then flushed small batches with spare
    /// pipeline while callers queued for slots, which is what kept batch
    /// writes from scaling with the silo count.
    /// </para>
    /// <para>
    /// With merging on, a dispatch that finds every slot in use joins the
    /// partition's next waiting dispatch instead. When that dispatch is
    /// admitted, every dispatch that joined it sends its entries in one
    /// <c>IWalShardGrain</c> call, and the partition appends each one exactly as
    /// it would have appended a separate call. Each caller keeps its own
    /// append-fence stamp, result, failure, retries, admission deadline
    /// (<see cref="WalAppendDispatchTimeout"/>) and dispatch deadline.
    /// <see cref="WalMaxPendingBatches"/> keeps its meaning: it still caps the
    /// grain calls a silo has in flight to one partition. A dispatch that finds
    /// a free slot goes alone, exactly as before.
    /// </para>
    /// <para>
    /// A partition hosted by a silo running an earlier build refuses the merged
    /// call before appending anything, and the writer re-sends its parts as
    /// individual calls, so a rolling upgrade needs no coordination. Set to
    /// <see langword="false"/> to give every dispatch its own slot and call;
    /// this exists as an escape hatch and as the control arm for throughput
    /// measurement. Read per call, so it can be changed at runtime.
    /// </para>
    /// </remarks>
    public bool WalMergeConcurrentDispatches { get; set; } = DefaultWalMergeConcurrentDispatches;

    /// <summary>Default value for <see cref="WalMergeConcurrentDispatches"/> (<c>true</c>). Merging only engages once a partition's writer slots are all in use, so an uncontended partition dispatches exactly as before.</summary>
    public const bool DefaultWalMergeConcurrentDispatches = true;


    /// <summary>
    /// Hard ceiling on how long a single per-shard WAL flush (the
    /// <see cref="IWalStorageProvider.AppendEncodedBatchAsync"/> call,
    /// and the post-failure tail resync against
    /// <see cref="IWalStorageProvider.GetHighestOffsetAsync"/>) may run
    /// before it is cancelled and surfaced to callers as a
    /// <see cref="LatticeSaturatedException"/> with
    /// <see cref="LatticeSaturationSource.WalStorageFault"/>, carrying the
    /// deadline's <see cref="TimeoutException"/> as its inner exception: the
    /// abandoned provider call may still land, so the outcome is unknown
    /// (issue #6863). Bounding the flush is what keeps
    /// a provider call that hangs indefinitely (for example against a
    /// partition left half-activated by a placement/reshard race) from
    /// pinning its in-flight slot forever: without a ceiling the slot is
    /// never removed from the in-flight chain, the chain saturates at
    /// <see cref="WalMaxPendingBatches"/>, and every subsequent append
    /// back-pressures behind a flush that will never settle - a
    /// steady-state stall with no fault and no activation recycle. With
    /// the ceiling the hung flush faults cleanly, the existing failure
    /// handler resynchronises the dense-offset tail from the provider,
    /// drains the chain, and callers retry. Defaults to
    /// <see cref="DefaultWalFlushTimeout"/> (15 seconds) - above the
    /// Azure Tables SDK's worst-case legitimate retry envelope under
    /// sustained throttling (~10 seconds: three exponential backoffs
    /// plus the call times), so a healthy flush never trips it, yet
    /// well below the SDK's per-try network timeout so a true hang is
    /// still caught and the wedged shard self-heals promptly. Set to
    /// <see cref="Timeout.InfiniteTimeSpan"/> to disable the ceiling and
    /// restore the historical unbounded-await behaviour; the registered
    /// options validator rejects any other non-positive value at
    /// first-resolve time.
    /// </summary>
    public TimeSpan WalFlushTimeout { get; set; } = DefaultWalFlushTimeout;

    /// <summary>Default value for <see cref="WalFlushTimeout"/> (15 seconds).</summary>
    public static readonly TimeSpan DefaultWalFlushTimeout = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Optional per-tree <see cref="IWalStorageProvider"/> resolver. When
    /// supplied, takes precedence over the DI-registered default for the
    /// matching tree id. <c>null</c> falls back to the singleton default
    /// (<see cref="InMemoryWalStorageProvider"/> unless replaced by the
    /// host).
    /// </summary>
    public Func<string, IWalStorageProvider>? WalStorageProvider { get; set; }

    /// <summary>
    /// Optional wall-clock hard ceiling for WAL retention. When set, the
    /// WAL garbage collector (<see cref="ILatticeWalGc"/>) trims entries
    /// whose <see cref="Orleans.Lattice.HybridLogicalClock.WallClockTicks"/>
    /// is older than <c>now - WalRetention</c> regardless of consumer
    /// cursor position - bounding worst-case disk usage even when a
    /// registered consumer is hopelessly behind. The lagging consumer
    /// then "falls off the log" on its next read, surfacing the gap to
    /// the auto-bootstrap trigger (replication-side concern).
    /// <para>
    /// <see langword="null"/> (the default) disables the ceiling: the GC
    /// predicate is purely <c>min(consumer cursors)</c>, and a lagging
    /// consumer pins the WAL until it catches up. When set, the value
    /// must be strictly greater than <see cref="TimeSpan.Zero"/>.
    /// </para>
    /// </summary>
    public TimeSpan? WalRetention { get; set; }

    /// <summary>
    /// Upper bound on the cadence at which the per-silo core WAL
    /// garbage-collection scheduler (<see cref="ILatticeWalGc"/>) runs a pass
    /// over a registered tree, so a durable-WAL host gets bounded WAL retention
    /// without the replication package and without any caller invoking
    /// <see cref="ILatticeWalGc.RunOnceAsync"/>.
    /// <para>
    /// Defaults to <see cref="DefaultWalGcInterval"/> (1 hour),
    /// <b>enabled</b>: the core library trims the WAL of every registered
    /// tree (replicated or not) at least once an hour, so the WAL can no
    /// longer grow without bound and <see cref="WalRetention"/> is
    /// effective out of the box. This is the <i>quiet-path</i> tick: a tree
    /// whose passes are reclaiming entries is collected far more often, down to
    /// <see cref="WalGcMinInterval"/>, and relaxes back to this interval once it
    /// has nothing left to reclaim. A pass is retention housekeeping, not a
    /// latency-sensitive operation, so the coarse ceiling keeps the idle
    /// storage cost low; a host that needs a tighter disk bound - a high write
    /// rate paired with a small <see cref="WalRetention"/> - can lower it, and
    /// <see cref="TimeSpan.Zero"/> (or any non-positive value) disables
    /// the scheduler entirely to restore the historical caller-driven
    /// behaviour.
    /// </para>
    /// <para>
    /// The scheduler composes with the replication maintenance grain
    /// (which collects replicated trees on its own faster cadence):
    /// <see cref="ILatticeWalGc.RunOnceAsync"/> and the underlying
    /// <see cref="IWalStorageProvider.TrimAsync"/> are idempotent, so a
    /// replicated tree collected by both drivers is trimmed safely. The
    /// pass honours the minimum consumer cursor and the leaf-materialiser
    /// checkpoint floor, so it never over-trims. This is a global knob
    /// read from the default (unnamed) options; per-tree overrides do not
    /// apply.
    /// </para>
    /// </summary>
    public TimeSpan WalGcInterval { get; set; } = DefaultWalGcInterval;

    /// <summary>
    /// Default value for <see cref="WalGcInterval"/> (1 hour, enabled).
    /// <para>
    /// Deliberately unchanged now that this value is the <i>ceiling</i> of the
    /// adaptive band rather than a fixed tick. Responsiveness is governed by
    /// <see cref="WalGcStartupDelay"/> (first pass within 30 seconds of start)
    /// and <see cref="WalGcMinInterval"/> (the floor a reclaiming tree collapses
    /// to), so lowering this ceiling would only make an <i>idle</i> tree poll
    /// more often - paying storage cost for passes that reclaim nothing - while
    /// buying no responsiveness on a tree that has work to do.
    /// </para>
    /// </summary>
    public static readonly TimeSpan DefaultWalGcInterval = TimeSpan.FromHours(1);

    /// <summary>
    /// Upper bound on the randomized delay before the per-silo WAL
    /// garbage-collection scheduler runs its <b>first</b> pass. The scheduler
    /// draws a uniform offset in <c>[WalGcStartupDelay / 2, WalGcStartupDelay)</c>
    /// so the first pass stays clear of the silo's activation window and no two
    /// silos in a rolling restart align their first fan-out.
    /// <para>
    /// Defaults to <see cref="DefaultWalGcStartupDelay"/> (30 seconds), so the
    /// first pass lands 15 to 30 seconds after start. Before this knob existed
    /// the first pass was staggered across <c>[WalGcInterval / 2,
    /// WalGcInterval)</c> - 30 to 60 minutes at the default cadence - so a host
    /// recreated more often than that never trimmed its WAL at all. Decoupling
    /// the startup stagger from the steady-state cadence keeps both properties
    /// (post-activation, de-correlated) while making reclamation reachable on a
    /// short-lived box.
    /// </para>
    /// <para>
    /// The effective window is capped at <see cref="WalGcInterval"/>, so a host
    /// that configures a cadence shorter than this knob is not made to wait
    /// longer than one interval for its first pass. Set
    /// <see cref="TimeSpan.Zero"/> (or any non-positive value) to run the first
    /// pass immediately, which forfeits both the activation-window guard and
    /// cross-silo de-correlation and is intended for single-silo hosts and
    /// tests. This is a global knob read from the default (unnamed) options;
    /// per-tree overrides do not apply, and the value is read once at start.
    /// </para>
    /// </summary>
    public TimeSpan WalGcStartupDelay { get; set; } = DefaultWalGcStartupDelay;

    /// <summary>Default value for <see cref="WalGcStartupDelay"/> (30 seconds).</summary>
    public static readonly TimeSpan DefaultWalGcStartupDelay = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Lower bound on the adaptive per-tree WAL garbage-collection cadence: the
    /// interval the scheduler falls back to for a tree whose last pass actually
    /// reclaimed entries, so a fast-growing log is collected promptly instead of
    /// waiting out a fixed <see cref="WalGcInterval"/> tick.
    /// <para>
    /// The scheduler keeps an independent cadence per tree inside the closed band
    /// <c>[WalGcMinInterval, WalGcInterval]</c>. A pass that trims at least one
    /// entry - the observation that the tree had backlog above the trim floor -
    /// snaps that tree back to this floor; a pass that trims nothing (or fails)
    /// doubles the tree's interval, up to <see cref="WalGcInterval"/> as the
    /// quiet-path ceiling. So a busy tree is collected at this cadence, an idle
    /// tree geometrically relaxes to the configured interval and costs nothing,
    /// and neither one can affect the other's schedule.
    /// </para>
    /// <para>
    /// Defaults to <see cref="DefaultWalGcMinInterval"/> (30 seconds). Set
    /// <see cref="TimeSpan.Zero"/> (or any non-positive value) to disable the
    /// adaptive cadence and restore a fixed <see cref="WalGcInterval"/> tick for
    /// every tree; a value above <see cref="WalGcInterval"/> is likewise clamped
    /// to the interval, which has the same effect. This knob does not change what
    /// a pass may reclaim - trim eligibility and the coverage-gated trim floor are
    /// untouched - only how often a pass runs. This is a global knob read from
    /// the default (unnamed) options; per-tree overrides do not apply, and the
    /// value is read once at start.
    /// </para>
    /// </summary>
    public TimeSpan WalGcMinInterval { get; set; } = DefaultWalGcMinInterval;

    /// <summary>Default value for <see cref="WalGcMinInterval"/> (30 seconds).</summary>
    public static readonly TimeSpan DefaultWalGcMinInterval = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Optional advisory per-tree ceiling, in bytes, on WAL size.
    /// When set and the byte-accounting core reports that a tree's WAL
    /// exceeds this value, the host-scheduled WAL garbage collector
    /// (<see cref="ILatticeWalGc"/>) lowers its effective trim frontier
    /// toward <see cref="WalBytePressureReclaimTarget"/> of the ceiling -
    /// but <b>only within the already-safe frontier</b> (the minimum
    /// consumer cursor intersected with the causal-stable frontier). The
    /// ceiling never blocks the write path and never trims past a live
    /// consumer's cursor: it is guidance that schedules safe trim work, not
    /// a hard quota that rejects mutations. When the bytes cannot be safely
    /// reclaimed (a consumer is lagging), the policy surfaces an advisory
    /// over-threshold signal and leaves the data intact.
    /// <para>
    /// <see langword="null"/> (the default) disables the policy entirely: the
    /// byte-pressure evaluator short-circuits with zero hot-path cost. When
    /// set, the value must be strictly positive.
    /// </para>
    /// <para>
    /// Deliberately left disabled. This is a capacity quota, not a retention
    /// mechanism: a correct value is a fraction of the volume the WAL lives on,
    /// which the library cannot know, and any value the library picked would be
    /// wrong for most deployments in one direction or the other. Enabling it also
    /// costs one <c>GetPhysicalByteSizeAsync</c> probe and one
    /// <c>GetRetainedByteSizeAsync</c> probe per WAL partition on every
    /// garbage-collection pass - the second samples the logical working set the
    /// <see cref="WalMaxRetainedBytesWorkingSetMultiple"/> rule below is checked
    /// against, and both are contractually O(1) reads that never scan the log -
    /// a cost every consumer would pay for a signal
    /// most do not need. Leaving it off does not blind an operator: the
    /// unconditional pass counter still reports every pass and its outcome, and
    /// reclaimed volume is visible through the entries-trimmed counter, so a tree
    /// reporting passes but no retained-byte samples is knowably "not measured"
    /// rather than "no backlog". Set it when the WAL volume has a hard size
    /// budget and the provider accounts bytes.
    /// </para>
    /// <para>
    /// <b>The ceiling bounds physical occupancy, not live payload.</b> It is
    /// compared against <c>IWalStorageProvider.GetPhysicalByteSizeAsync</c> -
    /// every byte the WAL occupies on disk, including per-record framing and
    /// dead payload that has been trimmed but not yet reclaimed by compaction.
    /// The property name predates that correction and is retained because it is
    /// public API. Before issue #3107 the comparison was made against the
    /// <i>retained</i> total, which counts live payload only; since a
    /// log-structured backend reclaims space only by rewriting the file, dead
    /// bytes are a designed-in component of occupancy up to the compaction
    /// threshold's share of the file, so a WAL could legitimately occupy
    /// approaching twice this ceiling while never reporting a breach. A
    /// provider that cannot report physical size falls back to the retained
    /// figure per partition and is understated to that same degree; both
    /// figures are surfaced separately on the storage-usage report so the gap
    /// is visible rather than inferred.
    /// </para>
    /// <para>
    /// <b>Size it above
    /// <see cref="WalMaxRetainedBytesWorkingSetMultiple"/> times the largest
    /// tree's logical working set.</b> This is not a style preference; it is
    /// what makes the ceiling reachable at all. Compaction is the mechanism that
    /// actually bounds a log-structured WAL, it is decided per shard, and with
    /// the file provider's absolute dead-byte ceiling disabled by default the
    /// sole trigger is its dead-byte <i>ratio</i> threshold (0.5). Designed
    /// steady-state physical occupancy is therefore about twice the live set.
    /// Since the comparison moved to physical bytes (issue #3107), a value below
    /// that multiple is unsatisfiable by construction: the tree breaches while
    /// perfectly healthy, and no amount of reclamation can bring it inside.
    /// </para>
    /// <para>
    /// Getting it wrong does not merely produce a spurious breach, it produces a
    /// <b>permanently armed advisory alarm</b>. Because
    /// <see cref="WalBytePressureReclaimTarget"/> defaults to 0.8, the disarm
    /// point of a ceiling set below the multiple sits <i>below</i> the natural
    /// floor of the tree's own compaction cycle, so the policy arms and never
    /// disarms - and an alarm that cannot clear cannot distinguish pathological
    /// growth from normal size, which is the one distinction it exists to draw.
    /// </para>
    /// <para>
    /// <b>The working set grows, so this is a rule with an expiry date.</b> A
    /// value calibrated once against a measured working set stops holding as soon
    /// as that set doubles, which is why nothing validates the rule at
    /// registration time: the working set is not knowable at startup, so a static
    /// check would be either vacuous or wrong. The condition is reported at
    /// runtime instead, by
    /// <see cref="LatticeMetrics.WalGcCeilingUnsatisfiable"/>, which every
    /// garbage-collection pass evaluates against the working set it just measured
    /// and which is zero-primed per tree so a flat zero is a measurement rather
    /// than silence (issue #3242).
    /// </para>
    /// </summary>
    public long? WalMaxRetainedBytes { get; set; }

    /// <summary>
    /// Byte ceiling at which the garbage collector stops holding a tree's WAL
    /// back for want of a durable materialiser offset floor, and resumes
    /// trimming it regardless (issue #3300). Defaults to
    /// <see cref="DefaultWalDurabilityHoldCeilingBytes"/> (256 MiB), so the hold
    /// is <b>on by default</b>; set it to <c>0</c> (or any non-positive value)
    /// to disable the hold entirely and restore the pre-#3300 behaviour byte for
    /// byte.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why this ships on rather than opt-in.</b> It was introduced default-off
    /// so that naming the condition could not change anyone's retention. That was
    /// the right call for the instrument and the wrong one for the remedy:
    /// default-off means the fix for issue #3300 is absent from every deployment
    /// that has not heard of issue #3300, which is all of them, so the defect
    /// stayed live and merely became legible. A remedy shipped switched off
    /// reproduces the failure it was written for.
    /// </para>
    /// <para>
    /// When this is set and positive, a partition whose durable offset floor is
    /// <b>absent</b> is not trimmed while the tree's WAL occupancy is below the
    /// ceiling. Absent means the collector could not establish that <i>any</i>
    /// leaf has durably applied <i>anything</i>, so it has no evidence that a
    /// single entry it is about to release has been written down anywhere. The
    /// pre-existing behaviour on that path is to trim anyway, which is how
    /// issue #3300 discarded eleven hours of writes while every counter the
    /// collector published read healthy.
    /// </para>
    /// <para>
    /// <b>The hold is bounded, and the bound is the point.</b> Refusing to trim
    /// outright would be the obvious fix and is the wrong one: a tree that has
    /// legitimately no materialiser wired never acquires a floor, so an
    /// unconditional hold grows its WAL without limit and recreates issue
    /// #3094. Retaining only up to a ceiling keeps the failure mode finite. Past
    /// the ceiling the collector trims, because an unbounded WAL is the worse of
    /// the two outages and the operator is entitled to have the node stay up.
    /// </para>
    /// <para>
    /// <b>Forced progress is reported, not silent.</b> Each partition trimmed
    /// past this ceiling without a durable floor increments
    /// <see cref="LatticeMetrics.WalGcDurabilityHoldForced"/>. That counter
    /// firing is not a tuning hint, it is the statement that this tree is
    /// actively discarding records nothing is known to have applied - the exact
    /// condition of issue #3300 - and it should be alerted on rather than
    /// tolerated. Raising the ceiling buys time; it does not fix anything.
    /// </para>
    /// <para>
    /// <b>The narrowness of the trigger is what makes default-on safe.</b> The
    /// hold engages only where the offset floor is <b>absent</b> - structurally,
    /// the branch tests <c>offsetFloor is null</c> - and never where a floor
    /// exists but has stopped advancing. That distinction is not a policy
    /// setting that a later edit could widen by accident: a stalled floor is a
    /// non-null value and cannot reach the branch at all. It matters because a
    /// stalled tree has some records covered, so holding it would retain an
    /// unbounded working set for a bounded benefit; an absent floor means
    /// nothing whatever is known to be applied, so every retained entry is a
    /// sole copy. A correctly-configured deployment with a materialiser wired
    /// has a present floor and therefore never enters this branch, which is why
    /// turning the default on moves no healthy consumer.
    /// </para>
    /// <para>
    /// <b>A hold that cannot be bounded does not engage.</b> The ceiling is
    /// measured against the tree's WAL occupancy bytes, so a provider that cannot
    /// report bytes leaves the hold with nothing to bound it. On that shape the
    /// hold declines and the pass trims as it did before, reporting
    /// <see cref="WalGcTrimStopReason.DurabilityUnverified"/> so the condition
    /// stays legible. While this knob was opt-in the opposite choice was
    /// correct - an operator who had switched the hold on had accepted its cost,
    /// and holding on an unmeasurable tree was safer than trimming on a check
    /// that never ran. Default-on inverts that: the unbounded shape would arrive
    /// unannounced on every deployment using such a provider, which is issue
    /// #3094 delivered by default. Bounded retention is the whole safety
    /// property of this mechanism, so where the bound cannot exist the mechanism
    /// does not run.
    /// </para>
    /// <para>
    /// Deliberately a separate knob from <see cref="WalMaxRetainedBytes"/>,
    /// which is an advisory pressure policy that never blocks a trim. Reusing it
    /// would have made a durability hold appear the moment an operator
    /// configured a byte budget, silently changing retention semantics for every
    /// deployment that already sets one.
    /// </para>
    /// </remarks>
    public long? WalDurabilityHoldCeilingBytes { get; set; } = DefaultWalDurabilityHoldCeilingBytes;

    /// <summary>
    /// Default ceiling for <see cref="WalDurabilityHoldCeilingBytes"/>: 256 MiB.
    /// </summary>
    /// <remarks>
    /// Sized to be generous for the only trees that can reach the hold at all -
    /// ones with no durable floor whatever, whose WAL is therefore pure
    /// accumulation rather than a working set - while staying small enough that
    /// the worst case it can produce is a bounded, single-tree overshoot rather
    /// than the unbounded growth of issue #3094. It buys time for an operator to
    /// notice <see cref="LatticeMetrics.WalGcDurabilityHoldForced"/>; it is not a
    /// capacity plan, and a tree that reaches it has a materialiser problem that
    /// raising this number will not fix.
    /// </remarks>
    public const long DefaultWalDurabilityHoldCeilingBytes = 256L * 1024 * 1024;

    /// <summary>
    /// The multiple of a tree's <i>logical</i> retained payload that
    /// <see cref="WalMaxRetainedBytes"/> must exceed for the ceiling to be
    /// reachable by a healthy tree, and the multiple
    /// <see cref="LatticeMetrics.WalGcCeilingUnsatisfiable"/> tests against.
    /// </summary>
    /// <remarks>
    /// <para>
    /// It is 2 because that is where a log-structured provider's compaction
    /// policy puts designed steady-state occupancy. Such a provider reclaims dead
    /// bytes only by rewriting a segment, and it rewrites when dead bytes reach a
    /// configured fraction <c>t</c> of total payload, so occupancy peaks at
    /// <c>live / (1 - t)</c>. The file provider's default ratio threshold is 0.5,
    /// giving <c>2 x live</c>.
    /// </para>
    /// <para>
    /// It is a constant here rather than a per-provider reading because the core
    /// library does not reference any storage provider package and so cannot see
    /// that threshold, and because the value is a sizing rule an operator applies
    /// by hand to a number they measured. A provider tuned to a larger threshold
    /// needs a correspondingly larger ceiling, so a tree sized to this multiple is
    /// the floor of the safe range and never the whole of it - treat a
    /// <see cref="LatticeMetrics.WalGcCeilingUnsatisfiable"/> zero as "not
    /// provably unsatisfiable", not as "comfortably sized".
    /// </para>
    /// </remarks>
    public const double WalMaxRetainedBytesWorkingSetMultiple = 2.0;

    /// <summary>
    /// Low-water fraction of <see cref="WalMaxRetainedBytes"/> that disarms the
    /// advisory byte-pressure policy, providing hysteresis so a tree hovering
    /// near the ceiling does not trigger a trim on every pass. The policy arms
    /// when WAL occupancy crosses the full ceiling (high-water) and re-triggers
    /// a byte-pressure trim on each pass until a trim drives occupancy bytes at
    /// or below <c>WalMaxRetainedBytes x WalBytePressureReclaimTarget</c>
    /// (low-water), at which point it disarms; growth that then stays inside the
    /// <c>(low-water, ceiling]</c> band does not re-trigger until the ceiling is
    /// crossed again. Defaults to <see cref="DefaultWalBytePressureReclaimTarget"/>
    /// (0.8). Must be in the open-closed interval <c>(0, 1]</c>; values outside
    /// that range are clamped at evaluation time. Ignored when
    /// <see cref="WalMaxRetainedBytes"/> is <see langword="null"/>.
    /// </summary>
    public double WalBytePressureReclaimTarget { get; set; } = DefaultWalBytePressureReclaimTarget;

    /// <summary>Default value for <see cref="WalBytePressureReclaimTarget"/> (0.8).</summary>
    public const double DefaultWalBytePressureReclaimTarget = 0.8;

    /// <summary>
    /// How long a <see cref="TreeStorageUsageReport"/> is cached by the
    /// per-tree storage-usage aggregator before the next call re-fans out
    /// across the tree's shards and partitions. Coalesces repeat dashboard
    /// scrapes so the observable-gauge measurement callbacks never fan out
    /// more than once per window. Defaults to
    /// <see cref="DefaultStorageUsageCacheTtl"/> (10 seconds). Set to
    /// <see cref="TimeSpan.Zero"/> to disable caching (every call fans out).
    /// </summary>
    public TimeSpan StorageUsageCacheTtl { get; set; } = DefaultStorageUsageCacheTtl;

    /// <summary>Default value for <see cref="StorageUsageCacheTtl"/> (10 seconds).</summary>
    public static readonly TimeSpan DefaultStorageUsageCacheTtl = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Cadence at which every silo's background storage-usage poller calls
    /// <see cref="ILatticeAdmin.PollWalUsageAsync"/> so the WAL-bytes and
    /// over-threshold storage gauges populate without any caller invoking
    /// <see cref="ILattice.GetStorageUsageAsync"/>. The poll path is
    /// activation-light: it touches only WAL partition grains, so idle trees
    /// stay cold. The poller runs on every silo (no leader election). Each
    /// tree's WAL-only aggregator publishes on its own host silo's sink, but
    /// the deep aggregator (and a resize copy's aggregators) can publish the
    /// same logical tree from a different silo, so more than one silo can
    /// export one tree's series: aggregate the storage gauges across silos
    /// with <c>max by (tree)</c>, not <c>sum by (tree)</c>.
    /// The snapshot-bytes, leaf-state-bytes, and total-bytes gauges are not
    /// refreshed by this poll; they populate on demand via
    /// <see cref="ILattice.GetStorageUsageAsync"/> /
    /// <see cref="ILatticeAdmin.RefreshStorageUsageAsync"/>, or on the optional
    /// <see cref="StorageUsageDeepPollInterval"/> cadence. This is a global
    /// knob read from the default (unnamed) options; per-tree overrides do not
    /// apply. Defaults to <see cref="DefaultStorageUsagePollInterval"/>
    /// (15 seconds). Set to <see cref="TimeSpan.Zero"/> or a negative value to
    /// disable the WAL poll (the gauges then only populate when the public API
    /// is called).
    /// </summary>
    public TimeSpan StorageUsagePollInterval { get; set; } = DefaultStorageUsagePollInterval;

    /// <summary>Default value for <see cref="StorageUsagePollInterval"/> (15 seconds).</summary>
    public static readonly TimeSpan DefaultStorageUsagePollInterval = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Optional cadence at which the background storage-usage poller also drives
    /// the <i>deep</i> per-tree aggregator so the snapshot-bytes, leaf-state-bytes,
    /// and total-bytes gauges populate without any caller invoking
    /// <see cref="ILattice.GetStorageUsageAsync"/>. The cheap
    /// <see cref="StorageUsagePollInterval"/> path refreshes only the WAL-bytes
    /// surface (it touches only WAL partition grains); this deep path additionally
    /// reads each shard root's incrementally-maintained byte totals (an O(1) read
    /// per shard root that never walks the leaf chain), so it is heavier than the
    /// WAL-only poll and activates each registered tree's shard roots. Defaults to
    /// <see cref="TimeSpan.Zero"/> (disabled), which preserves the activation-light
    /// poll: the deep gauges then populate only on demand via
    /// <see cref="ILattice.GetStorageUsageAsync"/> or the operator-driven
    /// <see cref="ILatticeAdmin.RefreshStorageUsageAsync"/>. Set a positive value
    /// (typically a small multiple of <see cref="StorageUsagePollInterval"/>) to
    /// keep the deep gauges live on a dashboard. A value at or below
    /// <see cref="TimeSpan.Zero"/> disables the deep poll. This is a global knob
    /// read from the default (unnamed) options; per-tree overrides do not apply.
    /// The deep poll never invokes the operator-driven force-refresh fan-out that
    /// re-walks every leaf, so it cannot pin idle leaves resident.
    /// </summary>
    public TimeSpan StorageUsageDeepPollInterval { get; set; } = DefaultStorageUsageDeepPollInterval;

    /// <summary>Default value for <see cref="StorageUsageDeepPollInterval"/> (<see cref="TimeSpan.Zero"/>, disabled).</summary>
    public static readonly TimeSpan DefaultStorageUsageDeepPollInterval = TimeSpan.Zero;

    /// <summary>
    /// Maximum number of trees a cluster-wide storage-usage roll-up
    /// (<see cref="ILatticeAdmin.GetTotalStorageUsageAsync"/>,
    /// <see cref="ILatticeAdmin.RefreshStorageUsageAsync"/>, and
    /// <see cref="ILatticeAdmin.PollWalUsageAsync"/>) samples concurrently.
    /// <para>
    /// The roll-up is a two-level fan-out and the levels <b>multiply</b>: each
    /// tree sampled concurrently fans out again to its own shard roots and WAL
    /// partitions (bounded by
    /// <see cref="MaxConcurrentStorageUsageSurfaces"/>), so the peak in-flight
    /// grain-call count is this value times that one. Left unbounded, a cluster
    /// of 90 trees at the default 64 shards and 8 WAL partitions dispatches
    /// roughly 6,500 concurrent calls in a single burst that all race one
    /// Orleans response deadline, and the roll-up fails wholesale with response
    /// timeouts rather than merely taking longer. Bounding both levels makes
    /// the roll-up degrade in <i>latency</i> instead.
    /// </para>
    /// Raising it shortens a roll-up on a large, healthy cluster; lowering it
    /// further reduces the burst a roll-up imposes on silos serving live
    /// traffic. The aggregated figures are identical under any bound - only the
    /// dispatch schedule changes, and per-tree result ordering is preserved.
    /// This is a cluster-wide knob read from the default (unnamed) options by
    /// the admin grain that drives the roll-up; per-tree overrides do not
    /// apply, because that grain is not keyed by tree. The inner, genuinely
    /// per-tree half of the same fan-out
    /// (<see cref="MaxConcurrentStorageUsageSurfaces"/>) <i>is</i> per-tree
    /// overridable. Defaults to
    /// <see cref="DefaultMaxConcurrentStorageUsageTrees"/> (8). Must be at least
    /// 1; values below 1 are clamped to 1 at the roll-up site.
    /// </summary>
    public int MaxConcurrentStorageUsageTrees { get; set; } = DefaultMaxConcurrentStorageUsageTrees;

    /// <summary>Default value for <see cref="MaxConcurrentStorageUsageTrees"/> (8).</summary>
    public const int DefaultMaxConcurrentStorageUsageTrees = 8;

    /// <summary>
    /// Maximum number of per-tree storage surfaces - shard roots plus WAL
    /// partitions - that a single tree's storage-usage aggregator
    /// (<see cref="ILattice.GetStorageUsageAsync"/>) queries concurrently. The
    /// bound spans both surface kinds jointly, so a tree never has more than
    /// this many usage reads outstanding regardless of how its shard count and
    /// <see cref="WalPartitions"/> divide.
    /// <para>
    /// This is the inner level of the two-level roll-up fan-out described on
    /// <see cref="MaxConcurrentStorageUsageTrees"/>; the two multiply into the
    /// cluster-wide peak. A wide tree (the default shard count is 64) would
    /// otherwise dispatch every shard-root read at once even for a single-tree
    /// report.
    /// </para>
    /// The report is byte-for-byte identical under any bound - only the
    /// dispatch schedule changes. Resolved per tree through
    /// <c>LatticeOptionsResolver</c>, like
    /// <see cref="MaxConcurrentSnapshotCaptures"/>, so a single very wide tree
    /// can narrow its own fan-out without changing the cluster-wide bound.
    /// Defaults to
    /// <see cref="DefaultMaxConcurrentStorageUsageSurfaces"/> (16). Must be at
    /// least 1; values below 1 are clamped to 1 at the fan-out site.
    /// </summary>
    public int MaxConcurrentStorageUsageSurfaces { get; set; } = DefaultMaxConcurrentStorageUsageSurfaces;

    /// <summary>Default value for <see cref="MaxConcurrentStorageUsageSurfaces"/> (16).</summary>
    public const int DefaultMaxConcurrentStorageUsageSurfaces = 16;

    /// <summary>
    /// Maximum number of retained-byte WAL usage scans a single silo runs at
    /// once, across every tree and WAL partition it hosts.
    /// <para>
    /// A retained-byte scan
    /// (<see cref="IWalStorageProvider.GetRetainedByteSizeAsync"/>) is a full
    /// manifest scan of one WAL partition on the Azure Table provider, issued
    /// against the same table the foreground appends write to. The
    /// storage-usage poll, the deep storage-usage roll-up and the on-demand
    /// <see cref="ILattice.GetStorageUsageAsync"/> all reach it, so without a
    /// silo-wide bound their fan-outs multiply into tens of concurrent scans
    /// that stall storage for every caller (issue #6017).
    /// </para>
    /// <para>
    /// The bound is enforced where the scan runs, in the WAL partition grain,
    /// so every usage path is covered. Admission does not queue: a scan that
    /// cannot take a slot within a short fixed wait (one second) is refused,
    /// and that partition reports its retained bytes as unavailable for that
    /// sample, which the storage-usage aggregators then cover with the
    /// partition's last-known figure. Each refusal is counted on
    /// <c>orleans.lattice.storage.usage_scans_refused</c> with
    /// <c>reason = slot</c>. The cheap physical-size read is not bounded.
    /// </para>
    /// This is a silo-wide knob read from the default (unnamed) options when
    /// the silo starts; per-tree overrides do not apply and a later change
    /// takes effect on the next silo start. Defaults to
    /// <see cref="DefaultMaxConcurrentWalUsageScansPerSilo"/> (4). Must be at
    /// least 1; options validation rejects smaller values.
    /// </summary>
    public int MaxConcurrentWalUsageScansPerSilo { get; set; } = DefaultMaxConcurrentWalUsageScansPerSilo;

    /// <summary>Default value for <see cref="MaxConcurrentWalUsageScansPerSilo"/> (4).</summary>
    public const int DefaultMaxConcurrentWalUsageScansPerSilo = 4;

    /// <summary>
    /// Whether this silo sheds background estate maintenance traffic per
    /// storage account while that account is saturated (epic #6907).
    /// <para>
    /// The estate load governor judges each storage target - a storage account
    /// when the provider can name it, otherwise the provider's registration key
    /// - and moves it to shedding the moment a precise storage-pressure input
    /// trips on it. While a target sheds, background estate work that touches
    /// it (WAL GC passes and reactivation drives, leaf coverage-lag drives,
    /// storage-usage polls, tombstone compaction and empty-leaf reclaim, new
    /// shard-healing folds and new hot-shard splits) is deferred, so foreground
    /// reads, writes and activations are not starved. Foreground work, raising
    /// any hold, deactivation durability, operator-initiated operations and
    /// replication shipping are never deferred, and shedding never lifts or
    /// reinterprets a pin. Work deferred for
    /// <see cref="EstateLoadSheddingMaxDeferral"/> runs anyway, one item at a
    /// time per target per silo, so WAL GC keeps making progress.
    /// </para>
    /// This is a silo-wide knob read from the default (unnamed) options when
    /// the silo starts; per-tree overrides do not apply and a later change takes
    /// effect on the next silo start. Defaults to
    /// <see cref="DefaultEstateLoadSheddingEnabled"/> (<see langword="true"/>).
    /// Set to <see langword="false"/> to admit all background work always.
    /// </summary>
    public bool EstateLoadSheddingEnabled { get; set; } = DefaultEstateLoadSheddingEnabled;

    /// <summary>Default value for <see cref="EstateLoadSheddingEnabled"/> (<see langword="true"/>).</summary>
    public const bool DefaultEstateLoadSheddingEnabled = true;

    /// <summary>
    /// How long a single storage call must take to count as a stall on its
    /// storage target, one of the inputs that moves the target to estate load
    /// shedding (see <see cref="EstateLoadSheddingEnabled"/>). Measured on
    /// foreground and background calls alike.
    /// <para>
    /// Silo-wide, read from the default (unnamed) options when the silo starts.
    /// Defaults to <see cref="DefaultEstateStorageStallThreshold"/> (10
    /// seconds). Must be positive; options validation rejects zero and negative
    /// values.
    /// </para>
    /// </summary>
    public TimeSpan EstateStorageStallThreshold { get; set; } = DefaultEstateStorageStallThreshold;

    /// <summary>Default value for <see cref="EstateStorageStallThreshold"/> (10 seconds).</summary>
    public static readonly TimeSpan DefaultEstateStorageStallThreshold = TimeSpan.FromSeconds(10);

    /// <summary>
    /// How long a shedding storage target must go without any tripped input
    /// before it starts to resume (see <see cref="EstateLoadSheddingEnabled"/>).
    /// Shedding starts on the first trip but ends only after this clean
    /// window, so a storage account is not driven straight back into
    /// saturation as soon as it recovers. A resuming target then releases
    /// deferred work in paced batches, never all at once, and sheds again on
    /// any trip.
    /// <para>
    /// Silo-wide, read from the default (unnamed) options when the silo starts.
    /// Defaults to <see cref="DefaultEstateLoadSheddingRecoveryWindow"/> (30
    /// seconds). Must be positive; options validation rejects zero and
    /// negative values.
    /// </para>
    /// </summary>
    public TimeSpan EstateLoadSheddingRecoveryWindow { get; set; } = DefaultEstateLoadSheddingRecoveryWindow;

    /// <summary>Default value for <see cref="EstateLoadSheddingRecoveryWindow"/> (30 seconds).</summary>
    public static readonly TimeSpan DefaultEstateLoadSheddingRecoveryWindow = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long background estate work may be deferred by estate load shedding
    /// before it runs anyway (see <see cref="EstateLoadSheddingEnabled"/>).
    /// Overdue work runs while its target still sheds, holding the target's
    /// single trickle token, oldest first, so at most one overdue item per
    /// target per silo runs at a time. This keeps WAL GC making progress under
    /// perpetual saturation; it does not promise GC keeps up with the write
    /// rate. A trickle token held for longer than this is presumed abandoned
    /// and reclaimed.
    /// <para>
    /// Silo-wide, read from the default (unnamed) options when the silo starts.
    /// Defaults to <see cref="DefaultEstateLoadSheddingMaxDeferral"/> (15
    /// minutes). Must be positive; options validation rejects zero and negative
    /// values.
    /// </para>
    /// </summary>
    public TimeSpan EstateLoadSheddingMaxDeferral { get; set; } = DefaultEstateLoadSheddingMaxDeferral;

    /// <summary>Default value for <see cref="EstateLoadSheddingMaxDeferral"/> (15 minutes).</summary>
    public static readonly TimeSpan DefaultEstateLoadSheddingMaxDeferral = TimeSpan.FromMinutes(15);

    /// <summary>
    /// Wall-clock budget a cluster-wide storage-usage roll-up
    /// (<see cref="ILatticeAdmin.GetTotalStorageUsageAsync"/>) may spend sampling
    /// trees before it stops dispatching and returns what it has.
    /// <para>
    /// Bounding the fan-out caps the <i>burst</i> a roll-up imposes, but it
    /// cannot cap the <i>total</i> work: a deep refresh re-walks every shard of
    /// every tree, so a large enough catalogue cannot be sampled inside one
    /// Orleans response deadline however gently it is dispatched. Without a
    /// budget the whole call then fails on the deadline and the caller learns
    /// nothing at all. With one, the trees sampled so far report real figures,
    /// the remainder report as not-answered, and
    /// <see cref="ClusterStorageUsageReport.Partial"/> is set - the same
    /// "an honest flagged lower bound beats a silently wrong or absent answer"
    /// rule the per-surface reporting follows.
    /// </para>
    /// Set it comfortably below the response deadline of the transport carrying
    /// the call, so the truncated report can still be returned. This is a
    /// cluster-wide knob read from the default (unnamed) options by the admin
    /// grain that drives the roll-up; per-tree overrides do not apply, because
    /// that grain is not keyed by tree. Defaults to
    /// <see cref="DefaultStorageUsageRollupBudget"/> (20 seconds). A
    /// non-positive value disables the budget, restoring the previous
    /// run-to-completion behaviour. A positive budget is armed as a
    /// cancellation timer, so options validation rejects one above
    /// <c>0xFFFFFFFE</c> milliseconds (about 49.7 days); use a non-positive
    /// value, not <see cref="TimeSpan.MaxValue"/>, to remove the budget.
    /// </summary>
    public TimeSpan StorageUsageRollupBudget { get; set; } = DefaultStorageUsageRollupBudget;

    /// <summary>Default value for <see cref="StorageUsageRollupBudget"/> (20 seconds).</summary>
    public static readonly TimeSpan DefaultStorageUsageRollupBudget = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Hard ceiling on how long a single outbound shard-to-shard write
    /// forward (the shadow-forward and cross-shard migration forwards a
    /// <c>ShardRootGrain</c> issues to a sibling shard while an adaptive
    /// split or online resize is in flight) may run before it is
    /// abandoned and surfaced to the forwarding turn as a
    /// <see cref="TimeoutException"/>. Bounding the forward is what keeps
    /// a forwarded write that targets a shard whose ownership is changing
    /// during the reshard swap phase - where Orleans can reject the
    /// outbound message and leave the caller-side await neither completing
    /// nor faulting - from pinning the foreground write pipeline
    /// indefinitely: without a ceiling the forwarding turn never returns,
    /// the lattice grain's per-shard fan-out saturates at its in-flight
    /// limit, and every subsequent write back-pressures behind a forward
    /// that will never settle - a steady-state stall with no fault and no
    /// activation recycle. With the ceiling the parked forward faults
    /// cleanly; convergence on the destination shard is already guaranteed
    /// by last-writer-wins plus the split coordinator's background drain,
    /// so the foreground write commits locally and the existing
    /// stale-routing retry loop re-runs the operation against refreshed
    /// routing once the swap has settled. Defaults to
    /// <see cref="DefaultShardForwardTimeout"/> (15 seconds) - above the
    /// worst-case legitimate cross-shard RPC envelope under a healthy
    /// split, yet well below the caller-side budget so a true park is
    /// caught and the wedged pipeline self-heals promptly. Set to
    /// <see cref="Timeout.InfiniteTimeSpan"/> to disable the ceiling and
    /// restore the historical unbounded-await behaviour; the registered
    /// options validator rejects any other non-positive value at
    /// first-resolve time.
    /// </summary>
    public TimeSpan ShardForwardTimeout { get; set; } = DefaultShardForwardTimeout;

    /// <summary>Default value for <see cref="ShardForwardTimeout"/> (15 seconds).</summary>
    public static readonly TimeSpan DefaultShardForwardTimeout = TimeSpan.FromSeconds(15);

    /// <summary>
    /// How long a bulk append waits on the best-effort catch-up drive of the
    /// shard's rightmost leaf before it reads the append tail (issue #6487).
    /// The drive replays the WAL backlog into that leaf so the appended leaves
    /// start near the head; it is itself bounded only by
    /// <see cref="StarvationDriveBudget"/> (five minutes by default), and the
    /// shard root that awaits it is non-reentrant, so an unbounded wait holds
    /// every other call to the shard - bulk appends, reads, sampling - past the
    /// Orleans response timeout under a large backlog. When the budget elapses
    /// the append proceeds at the leaf's current, lagging frontier, which only
    /// makes the graft's birth-hint cap more conservative; the drive keeps
    /// running on the leaf. Defaults to
    /// <see cref="DefaultBulkAppendCatchUpBudget"/> (10 seconds), well inside
    /// the default 30 second response timeout. Set to
    /// <see cref="Timeout.InfiniteTimeSpan"/> to wait for the drive unbounded;
    /// the registered options validator rejects any other non-positive value.
    /// </summary>
    public TimeSpan BulkAppendCatchUpBudget { get; set; } = DefaultBulkAppendCatchUpBudget;

    /// <summary>Default value for <see cref="BulkAppendCatchUpBudget"/> (10 seconds).</summary>
    public static readonly TimeSpan DefaultBulkAppendCatchUpBudget = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Ceiling on the emptiness probe that reshard and resize initiation run before
    /// taking their empty-tree fast paths.
    /// <para>
    /// <see cref="Orleans.Lattice.ILattice.ReshardAsync(int, System.Threading.CancellationToken)"/>
    /// and <see cref="Orleans.Lattice.ILattice.ResizeAsync(int, int, System.Threading.CancellationToken)"/>
    /// only need a boolean - "does this tree hold any live key?" - but the
    /// count that answers it is a strongly-consistent whole-tree fan-out that
    /// restarts whenever the shard map moves under it (see
    /// <see cref="MaxScanRetries"/>). Reshard initiation is precisely when
    /// that map is most likely to be churning: a caller may be writing
    /// concurrently, and a small leaf fan-out splits continuously. Unbounded,
    /// the probe can burn the whole caller-side response budget and time the
    /// operation out before it has even started.
    /// </para>
    /// <para>
    /// An inconclusive probe is treated as "not empty", which is not merely
    /// the safe direction but the accurate one: the only thing that makes the
    /// probe slow is concurrent split churn, and a tree whose topology is
    /// churning necessarily holds keys. A genuinely empty tree has nothing to
    /// churn, answers well inside the budget, and still takes the fast path.
    /// Defaults to <see cref="DefaultEmptyTreeProbeBudget"/> (10 seconds) -
    /// comfortably above a cold fan-out's activation-retry envelope, yet well
    /// below the caller-side budget. Set to
    /// <see cref="Timeout.InfiniteTimeSpan"/> to restore the historical
    /// unbounded-probe behaviour; the registered options validator rejects any
    /// other non-positive value at first-resolve time.
    /// </para>
    /// </summary>
    public TimeSpan EmptyTreeProbeBudget { get; set; } = DefaultEmptyTreeProbeBudget;

    /// <summary>Default value for <see cref="EmptyTreeProbeBudget"/> (10 seconds).</summary>
    public static readonly TimeSpan DefaultEmptyTreeProbeBudget = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Hard ceiling on how long a <c>ShardRootGrain</c>'s one-time
    /// activation-readiness seed (the cross-grain awaits a brand-new or
    /// freshly-reactivated shard runs the first time it prepares for an
    /// operation: the defensive state re-read, the tree-registry
    /// registration, the deterministic root-leaf initialization, and the
    /// initial shard-state write) may run before it is abandoned and
    /// surfaced to the preparing turn as a <see cref="TimeoutException"/>.
    /// Bounding the seed is what keeps a half-activated shard - one whose
    /// registry or leaf RPC Orleans rejected or parked during a startup
    /// reshard / membership change, leaving the caller-side await neither
    /// completing nor faulting - from holding the non-reentrant
    /// activation gate indefinitely: without a ceiling the seeding turn
    /// never returns, every interleaved read/write on that activation
    /// parks behind the held gate, the lattice grain's per-shard fan-out
    /// saturates at its in-flight limit, and the whole write pipeline
    /// wedges with no fault and no activation recycle until the
    /// caller-side Orleans response deadline (30 seconds by default) expires.
    /// With the ceiling the parked seed faults cleanly, the gate's
    /// <c>finally</c> releases, and the existing transient-exception retry
    /// envelope on every mutation path re-runs the seed against refreshed
    /// routing / registration once the startup reshard has settled. The
    /// seed's cross-grain steps are each idempotent on retry, so
    /// abandoning a parked seed never loses data or double-registers.
    /// Defaults to <see cref="DefaultActivationReadyTimeout"/> (15
    /// seconds) - above the worst-case legitimate first-activation RPC
    /// envelope under a healthy cluster, yet well below the caller-side
    /// budget so a true park is caught and the wedged pipeline self-heals
    /// promptly. Set to <see cref="Timeout.InfiniteTimeSpan"/> to disable
    /// the ceiling and restore the historical unbounded-await behaviour;
    /// the registered options validator rejects any other non-positive
    /// value at first-resolve time.
    /// </summary>
    public TimeSpan ActivationReadyTimeout { get; set; } = DefaultActivationReadyTimeout;

    /// <summary>Default value for <see cref="ActivationReadyTimeout"/> (15 seconds).</summary>
    public static readonly TimeSpan DefaultActivationReadyTimeout = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Maximum time an upward digest publish (the
    /// <c>ChildDigestSnapshot</c> propagation that a leaf or internal node issues
    /// to its parent after its projection digest changes) may park before it is
    /// abandoned. The publish is a cross-grain RPC that recurses up the
    /// internal-node chain toward the shard root. It is sent only after the internal node has released its
    /// non-reentrant split gate, and a parent whose gate is busy parks the
    /// incoming snapshot for the gate holder to fold rather than waiting for
    /// the gate, but an upward await can still be left neither completing nor
    /// faulting. With the ceiling the parked publish faults cleanly; the
    /// digest is staleness-tolerant, so the
    /// next mutation's dirty-flag publish re-drives convergence and no
    /// data or digest-count accuracy is lost (the exact-count invariant is
    /// preserved because the abandoned publish never partially applied at
    /// the parent). Defaults to
    /// <see cref="DefaultDigestPublishTimeout"/> (15 seconds) - above the
    /// worst-case legitimate per-hop digest-fold RPC envelope, yet below the
    /// Orleans default response timeout (30 seconds) so a true park is caught
    /// before the activation wedges. Set to
    /// <see cref="Timeout.InfiniteTimeSpan"/> to disable the ceiling and
    /// restore the historical unbounded-await behaviour; the registered
    /// options validator rejects any other non-positive value at
    /// first-resolve time.
    /// </summary>
    public TimeSpan DigestPublishTimeout { get; set; } = DefaultDigestPublishTimeout;

    /// <summary>Default value for <see cref="DigestPublishTimeout"/> (15 seconds).</summary>
    public static readonly TimeSpan DefaultDigestPublishTimeout = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Maximum time the per-tree WAL writer
    /// (<c>WalCommitLogWriter</c>) will wait on a single outbound
    /// cross-grain <c>IWalShardGrain.AppendBatchAsync</c> /
    /// <c>AppendAsync</c> dispatch before abandoning the await and
    /// surfacing a <see cref="LatticeSaturatedException"/> to the caller: source
    /// <see cref="LatticeSaturationSource.WalStorageFault"/> when the shard call
    /// outlived the deadline (it may still complete, so the outcome is unknown) and
    /// <see cref="LatticeSaturationSource.WalAdmission"/> when the append waited the
    /// deadline for a free admission slot (nothing dispatched), each with the
    /// deadline's <see cref="TimeoutException"/> inside (issue #6865). The
    /// dispatch is the request-path RPC from the producer-facing
    /// writer into the per-shard WAL grain; it is the outermost
    /// observable seam on the write pipeline and was historically
    /// unbounded on the writer side, so a wedged shard activation would
    /// hold every caller's dispatch parked until the Orleans response
    /// deadline (30 seconds by default) expired - a blind hang with no
    /// per-shard attribution. Bounding the dispatch converts
    /// that blind hang into a structured fault with per-shard counter
    /// attribution (<see cref="Orleans.Lattice.LatticeMetrics.WalAppendDispatchTimeouts"/>),
    /// so a wedged shard surfaces immediately and the request pipeline
    /// releases its slot rather than back-filling behind the wedge.
    /// This option does <b>not</b> fix the wedge mechanism itself - the
    /// grain-side flush / activation deadlines already bound their own
    /// regions - it bounds the symptom on the writer side and makes
    /// every wedge attributable to a specific
    /// <c>(tree, shard)</c> in O(timeout) instead of O(response
    /// timeout) time. Defaults to
    /// <see cref="DefaultWalAppendDispatchTimeout"/> (30 seconds) -
    /// above the legitimate envelope of a fully-saturated dispatch
    /// (one healthy flush + headroom). That equals the Orleans default
    /// response timeout rather than sitting below it, so at defaults the
    /// two deadlines coincide; set this below the response timeout the
    /// deployment runs with for the writer-side ceiling, and its
    /// per-shard attribution, to fire first. Set to
    /// <see cref="Timeout.InfiniteTimeSpan"/> to
    /// disable the ceiling and restore the historical unbounded-await
    /// behaviour; the registered options validator rejects any other
    /// non-positive value at first-resolve time.
    /// </summary>
    public TimeSpan WalAppendDispatchTimeout { get; set; } = DefaultWalAppendDispatchTimeout;

    /// <summary>Default value for <see cref="WalAppendDispatchTimeout"/> (30 seconds).</summary>
    public static readonly TimeSpan DefaultWalAppendDispatchTimeout = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Maximum time the per-shard WAL grain's <c>FlushAsync</c> may
    /// spend in its preflight region (the synchronous setup and
    /// initial scheduler yield that precede the bounded provider
    /// call) before the flush is abandoned and the slot drains. The
    /// preflight region is normally microseconds - it copies the
    /// already-encoded segments into the parallel arrays the provider
    /// expects and hands them over - but if the activation's grain
    /// scheduler never resumes the post-yield continuation (e.g. a
    /// startup reshard / membership change parked the activation, a
    /// non-cooperative work item is hogging the scheduler, or the
    /// activation is being torn down mid-flush), the slot sits in
    /// <c>_inFlight</c> with no deadline armed - the existing
    /// <see cref="WalFlushTimeout"/> only covers the provider call,
    /// which has not yet been issued - and the chain saturates at
    /// <see cref="WalMaxPendingBatches"/> with no fault and no
    /// activation recycle. With the ceiling the parked preflight
    /// faults cleanly - callers receive a <see cref="LatticeSaturatedException"/>
    /// with <see cref="LatticeSaturationSource.WalShardRefusal"/> (nothing was
    /// written; <see cref="LatticeShuttingDownException"/> during a host shutdown)
    /// carrying the deadline's <see cref="TimeoutException"/> (issue #6865) - routed
    /// through the normal failure handler, the slot drains, and the
    /// <see cref="Orleans.Lattice.LatticeMetrics.WalFlushPreflightTimeouts"/>
    /// counter attributes the trip to the affected
    /// <c>(tree, shard)</c>. Defaults to
    /// <see cref="DefaultWalFlushPreflightTimeout"/> (5 seconds) -
    /// orders of magnitude above the legitimate microsecond envelope,
    /// yet small enough that a genuinely stalled scheduler is caught
    /// before the writer-side dispatch deadline
    /// (<see cref="WalAppendDispatchTimeout"/>) trips. Set to
    /// <see cref="Timeout.InfiniteTimeSpan"/> to disable the ceiling
    /// and restore the historical unbounded-await behaviour; the
    /// registered options validator rejects any other non-positive
    /// value at first-resolve time.
    /// </summary>
    public TimeSpan WalFlushPreflightTimeout { get; set; } = DefaultWalFlushPreflightTimeout;

    /// <summary>Default value for <see cref="WalFlushPreflightTimeout"/> (5 seconds).</summary>
    public static readonly TimeSpan DefaultWalFlushPreflightTimeout = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Hard ceiling on how long a per-shard WAL grain's
    /// <c>OnDeactivateAsync</c> drain may run before the remaining
    /// in-flight slots are force-faulted and the chain is released so
    /// the activation can finish tearing down. Bounds the host-level
    /// SIGTERM drain so the silo's shutdown accounting (the
    /// benchmark host's <c>FINAL</c> line, an
    /// <see cref="Microsoft.Extensions.Hosting.IHostApplicationLifetime.ApplicationStopping"/>
    /// cancellation source) always settles within bounded time of the
    /// SIGTERM, regardless of whether the underlying storage provider
    /// is healthy.
    /// <para>
    /// Defends against the saturating-storage-account wedge: when the
    /// provider call's await is parked behind an SDK retry loop in
    /// pre-attempt back-off, the existing per-flush
    /// <see cref="WalFlushTimeout"/> may not fire promptly (the SDK
    /// observes cancellation only between attempts, not during
    /// back-off), so a chain with N in-flight slots can hold the
    /// deactivation indefinitely. With this budget the drain cancels
    /// every in-flight flush's cancellation token at entry, awaits the
    /// chain to settle naturally for up to <see cref="WalDrainBudget"/>,
    /// and then force-faults any slot that has not unlinked. Callers of a slot
    /// whose provider call may still land receive a
    /// <see cref="LatticeSaturatedException"/> with
    /// <see cref="LatticeSaturationSource.WalStorageFault"/>; appends never handed
    /// to the provider receive <see cref="LatticeSaturationSource.WalShardRefusal"/>,
    /// or <see cref="LatticeShuttingDownException"/> during a host shutdown; each
    /// carries the drain's <see cref="TimeoutException"/> (issue #6865). The faulted slot's ack TCSs are
    /// completed via the normal failure-handler path so callers parked
    /// on <c>AppendAsync</c> / <c>AppendBatchAsync</c> are released
    /// rather than parking through the rest of the host shutdown.
    /// </para>
    /// <para>
    /// Defaults to <see cref="DefaultWalDrainBudget"/>
    /// (75 seconds = <c>5 * <see cref="DefaultWalFlushTimeout"/></c>),
    /// chosen so a healthy chain with cap=16 in-flight flushes has
    /// time to drain naturally (each flush is itself bounded by
    /// <see cref="WalFlushTimeout"/>) while a wedged chain still
    /// surfaces within a bounded window of the SIGTERM. The
    /// <see cref="Orleans.Lattice.LatticeMetrics.WalShardDrainBudgetExpirations"/>
    /// counter attributes a budget-driven force-fault to the affected
    /// <c>(tree, shard)</c>. Set to
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> to
    /// disable the ceiling and restore the historical unbounded-drain
    /// behaviour; the registered options validator rejects any other
    /// non-positive value at first-resolve time.
    /// </para>
    /// </summary>
    public TimeSpan WalDrainBudget { get; set; } = DefaultWalDrainBudget;

    /// <summary>Default value for <see cref="WalDrainBudget"/> (75 seconds = 5 * <see cref="DefaultWalFlushTimeout"/>).</summary>
    public static readonly TimeSpan DefaultWalDrainBudget = TimeSpan.FromSeconds(75);

    /// <summary>
    /// Wall-clock ceiling on one WAL GC starvation drive
    /// (<c>DriveStarvedCheckpointAsync</c>), measured from the moment the drive
    /// claims a permit from the per-silo replay concurrency gate to the moment
    /// it gives that permit back. A drive that exceeds it is abandoned, its
    /// permit is released, and its in-flight latch is cleared (issue #3065).
    /// <para>
    /// <b>This bounds permit residency, not drive latency.</b> A healthy drive
    /// finishes in milliseconds and never approaches it. What it defends
    /// against is a drive parked in an await that never returns: the guarded
    /// region reaches host-supplied storage, whose cancellation behaviour is
    /// not this library's to assume, and a permit lost there is lost for the
    /// lifetime of the process because the gate is sized once and is never
    /// re-created or topped up. A production silo was measured holding both of
    /// its two permits for 66.8 minutes with 345 activations queued behind them
    /// and not one acquisition in 102 seconds, which wedges the whole
    /// cold-activation path and with it WAL GC.
    /// </para>
    /// <para>
    /// <b>Abandonment is not destructive, which is what makes a finite ceiling
    /// safe.</b> Replay banks its absorbed prefix at every slice boundary, so
    /// an abandoned drive keeps whatever it achieved and the next one replays a
    /// strictly shorter - and therefore strictly cheaper - gap. The cost of
    /// setting this too low is repeated work, not lost work.
    /// </para>
    /// <para>
    /// Defaults to <see cref="DefaultStarvationDriveBudget"/>
    /// (5 minutes = <c>4 * <see cref="DefaultWalDrainBudget"/></c>). The
    /// derivation has two sides. A drive issues at most
    /// <c><see cref="MaxLeafReplayEntries"/> / <see cref="WalReplaySliceBudget"/></c>
    /// slice reads - 40 at the defaults - so the default budget admits an
    /// average of 7.5 seconds per read at the maximum permitted replay size,
    /// against a healthy read of well under a millisecond and a standard
    /// per-storage-operation ceiling (<see cref="WalFlushTimeout"/>) of 15
    /// seconds. On the other side the gate ceiling is
    /// <c>min(ProcessorCount, container CPU grant)</c> - two on the host that
    /// produced the measurement above - so a parked drive costs one budget of
    /// cold-activation availability per permit, which is why the ceiling is
    /// minutes rather than the tens of minutes the unbounded region reached.
    /// </para>
    /// <para>
    /// Configurable because the derivation is a function of three other
    /// configurable quantities: <see cref="MaxLeafReplayEntries"/>,
    /// <see cref="WalReplaySliceBudget"/>, and the cluster response timeout
    /// that self-limits each individual slice read. A host that raises any of
    /// them, or that runs against storage materially slower than the 7.5
    /// seconds per read implied above, must be able to raise this with them.
    /// </para>
    /// <para>
    /// <b>There is no value that disables the ceiling</b>, and this option
    /// deliberately does not accept
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> the way
    /// <see cref="WalDrainBudget"/> and <see cref="WalSaturationSampleInterval"/>
    /// do. For those two, the infinite value restores an earlier behaviour that
    /// was merely unbounded; here it would restore the defect itself. The
    /// registered options validator rejects any non-positive value, infinite
    /// included, at first-resolve time.
    /// </para>
    /// </summary>
    public TimeSpan StarvationDriveBudget { get; set; } = DefaultStarvationDriveBudget;

    /// <summary>
    /// Default value for <see cref="StarvationDriveBudget"/>
    /// (5 minutes = <c>4 * <see cref="DefaultWalDrainBudget"/></c>).
    /// <para>
    /// Expressed as a multiple of <see cref="DefaultWalDrainBudget"/> rather
    /// than as a fresh literal because that constant is already this library's
    /// answer to "how long may one WAL-facing operation be given to settle
    /// against a provider that may be wedged", and is itself declared as
    /// <c>5 * <see cref="DefaultWalFlushTimeout"/></c>. Binding to it keeps the
    /// two moving together if the house view of provider latency changes,
    /// instead of leaving a second independent number to drift.
    /// </para>
    /// <para>
    /// <b>Declared below <see cref="DefaultWalDrainBudget"/>, and that ordering
    /// is load-bearing.</b> Static field initialisers run in declaration order,
    /// so a <c>static readonly</c> derived from one declared further down the
    /// file would silently initialise from <see cref="TimeSpan.Zero"/> rather
    /// than throw - and a zero budget here abandons every drive instantly,
    /// which presents as the drive never working rather than as a broken
    /// constant. This is the same declaration-order hazard the repository's
    /// metrics convention documents for <c>Meter</c> fields, in a different
    /// guise and without the null-dereference that makes that one loud.
    /// </para>
    /// </summary>
    public static readonly TimeSpan DefaultStarvationDriveBudget = 4 * DefaultWalDrainBudget;

    /// <summary>
    /// The longest one leaf data operation waits for its activation's WAL replay
    /// barrier before it fails with a retryable <see cref="LatticeSaturatedException"/>
    /// (<see cref="LatticeSaturationSource.ReplayPermitAdmission"/>). A point operation's
    /// refusal carries the budget's <see cref="TimeoutException"/> as its inner exception;
    /// nothing was applied, because every leaf write awaits the barrier first (issue #6865).
    /// Defaults to
    /// <see cref="DefaultLeafReplayBarrierWaitBudget"/> (15 seconds).
    /// <para>
    /// Every leaf read and write awaits the replay barrier, and leaf calls do not
    /// interleave, so a replay parked indefinitely - for example waiting for a
    /// per-silo replay permit - used to park the request waiting on it and every
    /// request queued behind it for the life of the activation (issue #6447). The
    /// budget bounds each wait. A replay that has read and applied nothing for
    /// <c>4</c> budgets is treated as parked: the request whose budget fires
    /// cancels it, and the next request arms a fresh one, which starts once the
    /// cancelled one has ended. If that takes <c>4</c> more budgets, the leaf ends
    /// its activation and opens in a new one (issue #7004).
    /// </para>
    /// <para>
    /// Once one operation has waited a whole budget, an operation on given keys is refused at
    /// once until the leaf is open, except <c>SetManyAsync</c> (issue #7015). A shard serves most of its calls one at a time,
    /// so a wait per call would hold up the other leaves of the shard.
    /// </para>
    /// <para>
    /// Must be positive. There is no supported way to switch the bound off,
    /// because an unbounded wait restores the wedge this option exists to close.
    /// Keep it below <see cref="MaxScanPageStallDuration"/> so a scan page sees the
    /// leaf fail rather than stall.
    /// </para>
    /// </summary>
    public TimeSpan LeafReplayBarrierWaitBudget { get; set; } = DefaultLeafReplayBarrierWaitBudget;

    /// <summary>
    /// Default value for <see cref="LeafReplayBarrierWaitBudget"/> (15 seconds),
    /// below the default <see cref="MaxScanPageStallDuration"/> of 25 seconds.
    /// </summary>
    public static readonly TimeSpan DefaultLeafReplayBarrierWaitBudget = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Cadence at which the silo-scoped sampler that backs
    /// <see cref="Orleans.Lattice.IWalSaturationSignal"/> and
    /// <see cref="Orleans.Lattice.IWalSaturationObserver"/> recomputes
    /// the per-tree saturation state from the writer-side admission
    /// gate and the recent dispatch-timeout-trip rate. A shorter
    /// interval lowers the worst-case transition latency observers
    /// see (the bound is one sample interval beyond the underlying
    /// signal crossing the threshold) at the cost of slightly more
    /// timer-driven sampler work. Defaults to
    /// <see cref="DefaultWalSaturationSampleInterval"/> (200 ms),
    /// chosen so subscribers transition well within the one-second
    /// bound the public surface promises while keeping the sampler
    /// at a negligible CPU footprint on an idle silo. Set to
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> to
    /// disable the sampler entirely (the signal stays
    /// <see cref="Orleans.Lattice.WalSaturationState.Healthy"/>
    /// forever); the registered options validator rejects any other
    /// non-positive value at first-resolve time.
    /// </summary>
    public TimeSpan WalSaturationSampleInterval { get; set; } = DefaultWalSaturationSampleInterval;

    /// <summary>Default value for <see cref="WalSaturationSampleInterval"/> (200 ms).</summary>
    public static readonly TimeSpan DefaultWalSaturationSampleInterval = TimeSpan.FromMilliseconds(200);

    /// <summary>
    /// Per-partition admission-depth ratio (in <c>[0.0, 1.0]</c>) at or
    /// above which the saturation signal raises a tree to
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>. The
    /// ratio is computed as
    /// <c>in_flight / <see cref="WalMaxPendingBatches"/></c> on each
    /// partition; the tree's state is the worst-case across its
    /// partitions. Below the ratio the tree stays
    /// <see cref="Orleans.Lattice.WalSaturationState.Healthy"/>; at or
    /// above the ratio it advances to
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>. With
    /// <see cref="WalSaturationAcuteOnly"/> at its default <see langword="true"/>,
    /// even an at-cap partition with parked callers remains Throttled; acute signals
    /// such as dispatch-timeout, provider-failure, or flush-latency thresholds drive
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>.
    /// Defaults to <see cref="DefaultWalSaturationThrottledRatio"/>
    /// (0.75) - far enough above steady-state pipeline depth that
    /// healthy bursts do not flap the state, while still leaving a
    /// 25%-of-cap headroom for callers to slow down before the cap
    /// pins. Must be in the inclusive range <c>[0.0, 1.0]</c>.
    /// </summary>
    public double WalSaturationThrottledRatio { get; set; } = DefaultWalSaturationThrottledRatio;

    /// <summary>Default value for <see cref="WalSaturationThrottledRatio"/> (0.75).</summary>
    public const double DefaultWalSaturationThrottledRatio = 0.75;

    /// <summary>
    /// Minimum number of
    /// <c>orleans.lattice.wal.append_dispatch.timeouts</c> trips
    /// observed within a single
    /// <see cref="WalSaturationSampleInterval"/> sample window that
    /// raises a tree to
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// regardless of admission-semaphore depth. Captures the
    /// dispatch-deadline failure-tail of the saturation regime
    /// (parked dispatches abandoned because a downstream shard wedged)
    /// in addition to the admission-depth fast signal. Defaults to
    /// <see cref="DefaultWalSaturationDispatchTimeoutThreshold"/>
    /// (1), so even a single dispatch-timeout trip in a sample window
    /// flags the affected tree as saturated; raise it on dashboards
    /// where occasional single trips are expected without operator
    /// concern. Must be greater than or equal to 1.
    /// </summary>
    public int WalSaturationDispatchTimeoutThreshold { get; set; } = DefaultWalSaturationDispatchTimeoutThreshold;

    /// <summary>Default value for <see cref="WalSaturationDispatchTimeoutThreshold"/> (1).</summary>
    public const int DefaultWalSaturationDispatchTimeoutThreshold = 1;

    /// <summary>
    /// Minimum number of provider-side commit failures (any
    /// <see cref="System.Exception"/> surfaced from a downstream
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.IWalShardGrain.AppendAsync(Orleans.Lattice.WalRecord, System.Threading.CancellationToken)"/>
    /// / <see cref="Orleans.Lattice.BPlusTree.Grains.IWalShardGrain.AppendBatchAsync(System.Collections.Generic.IReadOnlyList{Orleans.Lattice.WalRecord}, System.Threading.CancellationToken)"/>
    /// dispatch other than the writer-side
    /// <see cref="System.TimeoutException"/> already captured by
    /// <see cref="WalSaturationDispatchTimeoutThreshold"/>) observed
    /// within a single <see cref="WalSaturationSampleInterval"/>
    /// sample window that raises a tree to
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// regardless of admission-semaphore depth and dispatch-timeout
    /// trips. Captures the third saturation regime the writer side
    /// cannot otherwise surface: a downstream storage provider whose
    /// commit calls return quickly (so neither the admission depth nor
    /// the dispatch deadline ever crosses the threshold) but
    /// terminally fail at a high rate, e.g. an Azure Tables single-
    /// account 409-Conflict burst where the SDK retry races a server-
    /// side-already-committed transaction. Without this input, a
    /// caller saw the failure tail (a <c>SetAsync</c> /
    /// <c>SetManyAsync</c> faulted) but the per-tree saturation signal
    /// stayed <see cref="Orleans.Lattice.WalSaturationState.Healthy"/>
    /// and any back-pressure consumer (the bench TCP reader, an
    /// upstream load balancer) had no leading-edge surface to slow
    /// down before the leak became visible at the operator level.
    /// Defaults to <see cref="DefaultWalSaturationProviderFailureRateThreshold"/>
    /// (1), so even a single provider failure in a sample window
    /// flags the affected tree as saturated; raise it on dashboards
    /// where occasional single failures are expected without operator
    /// concern. Set to <c>0</c> to disable the trigger entirely
    /// (matches the <c>InfiniteTimeSpan</c> sentinel on the other
    /// saturation options); the registered options validator rejects
    /// negative values at first-resolve time.
    /// </summary>
    public int WalSaturationProviderFailureRateThreshold { get; set; } = DefaultWalSaturationProviderFailureRateThreshold;

    /// <summary>Default value for <see cref="WalSaturationProviderFailureRateThreshold"/> (1).</summary>
    public const int DefaultWalSaturationProviderFailureRateThreshold = 1;

    /// <summary>
    /// Window after the most-recently observed
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// transition during which the saturation classifier holds a tree
    /// at or above <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>
    /// regardless of the current sampler tick's per-partition depth
    /// observation. Defends against the bursty per-partition WAL
    /// drain pattern where one partition fills to cap, drains
    /// entirely in the next tick, and the next partition then fills:
    /// without the window, the per-tick <c>max(depth_ratio)</c> across
    /// partitions oscillates between ~1.0 and ~0.0 inside a single
    /// sampler period and the classifier flaps
    /// <see cref="Orleans.Lattice.WalSaturationState.Healthy"/> &lt;-&gt;
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/> at
    /// the sampler cadence, leaving the
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>
    /// advisory regime effectively unobservable. With the window the
    /// classifier upgrades a transient
    /// <see cref="Orleans.Lattice.WalSaturationState.Healthy"/>
    /// classification to
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/> for
    /// the duration of the window after a
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// observation, so callers see the regime persist as the natural
    /// lead-up and fall-back state around saturation episodes.
    /// <para>
    /// Does not affect the
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// detection itself - that still fires on the current tick's
    /// at-cap condition, so the
    /// <see cref="Orleans.Lattice.WalSaturationState.Healthy"/>
    /// -&gt;
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// transition latency remains bounded by one
    /// <see cref="WalSaturationSampleInterval"/>. Does not affect
    /// the recovery path either: once the window expires AND the
    /// current tick observes no saturation pressure, the tree drops
    /// to <see cref="Orleans.Lattice.WalSaturationState.Healthy"/>
    /// and any pending
    /// <see cref="Orleans.Lattice.IWalSaturationSignal.WaitForHealthyAsync(string, System.Threading.CancellationToken)"/>
    /// completes - so the public saturation-signal contract that
    /// recovery latency is bounded by one sample interval after the
    /// underlying signal clears still holds; the window only delays
    /// it by the configured value.
    /// </para>
    /// <para>
    /// Defaults to <see cref="DefaultWalSaturationRecoveryWindow"/>
    /// (1 second) - long enough to span the typical multi-partition
    /// burst cycle at <see cref="WalPartitions"/> = 8 and
    /// <see cref="WalMaxPendingBatches"/> = 16 (one partition
    /// completing its cycle within several sampler ticks of the
    /// previous), short enough that a genuinely-recovered tree
    /// surfaces back to <see cref="Orleans.Lattice.WalSaturationState.Healthy"/>
    /// within one second of the underlying signal clearing. Set to
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> to
    /// hold a tree at <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>
    /// forever after the first
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// observation - useful for tests that want a sticky
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>
    /// floor without arming a wall-clock dependency. Set to
    /// <see cref="System.TimeSpan.Zero"/> to disable the window
    /// entirely and restore the pre-fix classifier behaviour where
    /// the per-tick depth observation drives the regime directly;
    /// the registered options validator rejects any other negative
    /// value at first-resolve time.
    /// </para>
    /// </summary>
    public TimeSpan WalSaturationRecoveryWindow { get; set; } = DefaultWalSaturationRecoveryWindow;

    /// <summary>Default value for <see cref="WalSaturationRecoveryWindow"/> (1 second).</summary>
    public static readonly TimeSpan DefaultWalSaturationRecoveryWindow = TimeSpan.FromSeconds(1);

    /// <summary>
    /// (#3402) Maximum number of callers parked at the WAL admission
    /// saturation gate that one sampler tick may release when a
    /// partition reads
    /// <see cref="Orleans.Lattice.WalSaturationState.Healthy"/>.
    /// Defaults to <see cref="DefaultWalSaturationRecoveryReleaseBatch"/>
    /// (16). Set to <c>0</c> to release every parked caller at once,
    /// restoring the pre-fix behaviour; the registered options validator
    /// rejects a negative value at first-resolve time.
    /// <para>
    /// <b>Why the release must be paced.</b> Recovery used to complete
    /// every parked waiter in a single pass on the
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/> to
    /// <see cref="Orleans.Lattice.WalSaturationState.Healthy"/> edge.
    /// Once the parked population exceeds what the partition's admission
    /// pipeline can absorb (<see cref="WalMaxPendingBatches"/>), the
    /// released herd re-saturates the partition before any meaningful
    /// drain, the signal flips straight back, and the cycle repeats
    /// without net progress. The gate then behaves as an absorbing
    /// state rather than a back-pressure valve: at eight silos the rig
    /// measured zero saturation recoveries against 388,740 refusals,
    /// with the WAL append pipeline observed <i>empty</i> at the median
    /// (<c>wal.append.in_flight</c> p50 of 0) and storage latency less
    /// than half the healthy four-silo rung. The partition was refusing
    /// work while the resource it protects sat idle.
    /// </para>
    /// <para>
    /// <b>Why this default.</b> 16 matches
    /// <see cref="DefaultWalMaxPendingBatches"/>, so one tick admits at
    /// most one pipeline-fill. At the
    /// <see cref="DefaultWalSaturationSampleInterval"/> of 200 ms that
    /// paces roughly 80 admissions per second per partition, which
    /// comfortably exceeds the offered per-partition append rate at the
    /// rung where the collapse was observed, so the pacing bounds the
    /// recovery burst without becoming the new bottleneck. Raise it
    /// alongside <see cref="WalMaxPendingBatches"/> if you widen the
    /// pipeline.
    /// </para>
    /// <para>
    /// <b>Parked callers are not stranded by a partial release.</b> The
    /// sampler re-evaluates every partition on every tick, and the
    /// release is driven by the partition <i>reading</i> Healthy rather
    /// than by the recovery edge, so a backlog larger than one batch
    /// drains across consecutive ticks instead of waiting for the next
    /// saturation cycle.
    /// </para>
    /// </summary>
    public int WalSaturationRecoveryReleaseBatch { get; set; } = DefaultWalSaturationRecoveryReleaseBatch;

    /// <summary>
    /// Default value for <see cref="WalSaturationRecoveryReleaseBatch"/>
    /// (16, matching <see cref="DefaultWalMaxPendingBatches"/>).
    /// </summary>
    public const int DefaultWalSaturationRecoveryReleaseBatch = 16;

    /// <summary>
    /// (#3348) When <see langword="true"/>, only <em>acute</em> causes -
    /// dispatch-timeout trips, provider failures, and sustained flush latency -
    /// classify a WAL partition as
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>. A partition
    /// whose admission semaphore is merely at its cap then reads
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>, and a caller
    /// parked at the writer's admission gate resumes as soon as its partition
    /// leaves Saturated rather than waiting for it to read Healthy.
    /// <para>
    /// <b>Why.</b> At-cap is the steady state of a well-pipelined partition,
    /// not a fault: the admission semaphore already bounds in-flight work at
    /// the cap, which is the back-pressure. Classifying it Saturated closes the
    /// admission gate on healthy traffic, and the gate then holds each parked
    /// append until Healthy, which the
    /// <see cref="WalSaturationRecoveryWindow"/> hysteresis and the paced
    /// <see cref="WalSaturationRecoveryReleaseBatch"/> release both defer. On
    /// the multi-silo <c>set-many</c> rig this gate wait, not the WAL hop, was
    /// the dominant per-append cost (654 ms of an 812 ms mean at eight silos),
    /// and a caller arriving during the same Throttled window passed straight
    /// through, so the parked caller was held on a stricter condition than the
    /// one that admits a newcomer.
    /// </para>
    /// <para>
    /// <b>Default is <see langword="true"/>.</b> The historical at-cap
    /// classification is the #3348 defect, so the corrected verdict is the
    /// default. It changes when
    /// <see cref="Orleans.Lattice.IWalSaturationSignal"/> reports Saturated to
    /// every consumer - replication flow control, the atomic-write quiesce,
    /// cursors, view back-pressure, scaling pressure and the
    /// <c>UnhealthyOnWalSaturated</c> health check, dashboards - which now see
    /// an at-cap partition as Throttled. It only ever reports Saturated less
    /// often, so callers observe
    /// <see cref="Orleans.Lattice.LatticeSaturatedException"/> less often,
    /// never in a new place. Set it to <see langword="false"/> to restore the
    /// historical classification exactly.
    /// </para>
    /// <para>
    /// The sampler reads this value silo-wide (from the unnamed options
    /// instance), like the other <c>WalSaturation*</c> classifier options, so
    /// set it globally rather than per tree.
    /// </para>
    /// </summary>
    public bool WalSaturationAcuteOnly { get; set; } = DefaultWalSaturationAcuteOnly;

    /// <summary>
    /// Default value for <see cref="WalSaturationAcuteOnly"/>
    /// (<see langword="true"/> - an admission semaphore at its cap classifies
    /// Throttled; only acute causes classify Saturated).
    /// </summary>
    public const bool DefaultWalSaturationAcuteOnly = true;

    /// <summary>
    /// Optional per-flush latency threshold that, when crossed for
    /// <see cref="WalSaturationFlushLatencySampleWindows"/> consecutive
    /// sampler ticks, escalates the affected tree to
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// regardless of admission-semaphore depth, dispatch-timeout count,
    /// or provider-failure count. Defaults to <c>null</c> (disabled);
    /// when set, the classifier gains a fourth Saturated input on top of
    /// the existing depth-ratio, dispatch-timeout, and provider-failure
    /// branches.
    /// <para>
    /// <b>Why a flush-latency input.</b> The original three classifier
    /// inputs leave a workload-shape blind spot on small-batch
    /// workloads (e.g. single-entry <c>SetAsync</c>): the per-call batch
    /// entries are 1, so the per-partition WAL admission semaphore
    /// never fills to the
    /// <see cref="WalSaturationThrottledRatio"/> cap and the depth-
    /// ratio path never trips; the writer-side
    /// <see cref="WalAppendDispatchTimeout"/> takes longer to expire
    /// than the wedge takes to form; and terminal provider failures
    /// happen late in the regime (after the SDK has exhausted internal
    /// retries). Sustained slow flushes are the leading-edge signal on
    /// these workloads. When the per-shard
    /// <c>orleans.lattice.wal.append.provider.duration</c> observation
    /// crosses this threshold the writer increments a per-(tree, shard)
    /// trip counter; the sampler reads the per-window delta and applies
    /// the consecutive-window check described on
    /// <see cref="WalSaturationFlushLatencySampleWindows"/>.
    /// </para>
    /// <para>
    /// <b>Why opt-in and consecutive-window-gated.</b> The default
    /// classifier-input set (admission depth, dispatch-timeout count,
    /// provider-failure count) already closes the canonical large-batch
    /// regime via the indirect <c>HasParkedCallers</c> signal that the
    /// writer-side admission gate produces under saturation. The
    /// flush-latency input is a belt-and-braces leading-edge surface
    /// for workload shapes where the indirect signal is too thin; it
    /// stays disabled by default so a single flush-latency spike on a
    /// healthy host cannot flip the regime. The consecutive-window
    /// requirement defends against single-shot flush-latency outliers
    /// (a GC pause, a transient transport hiccup) so only sustained
    /// slow-flush regimes escalate.
    /// </para>
    /// <para>
    /// <b>Sizing.</b> Pick a threshold well above the steady-state
    /// p99 of <c>orleans.lattice.wal.append.provider.duration</c> on the
    /// healthy host so routine latency variance never trips it. A
    /// typical Azure Tables operating point sits at sub-100 ms p99 on a
    /// well-provisioned account; a threshold of 500 ms - 1 s with
    /// <see cref="WalSaturationFlushLatencySampleWindows"/> = 3 yields a
    /// 600 ms - 3 s detection latency at the default
    /// <see cref="WalSaturationSampleInterval"/> (200 ms) - faster than
    /// the writer-side <see cref="WalAppendDispatchTimeout"/> default
    /// (30 s) and still inside the
    /// <see cref="WalAdmissionSaturationWaitBudget"/> default (5 s),
    /// so the new input arms the admission gate's saturation refusal
    /// before the dispatch deadline would otherwise surface as a
    /// timeout.
    /// </para>
    /// <para>
    /// Set to <c>null</c> (the default) to disable the input entirely;
    /// the classifier observes its historical three-input behaviour
    /// exactly. The registered options validator rejects any
    /// non-positive value when the option is set.
    /// </para>
    /// </summary>
    public TimeSpan? WalSaturationFlushLatencyThreshold { get; set; }

    /// <summary>
    /// Number of consecutive sampler ticks during which the per-(tree,
    /// shard) <c>orleans.lattice.wal.append.provider.duration</c>
    /// observation must exceed
    /// <see cref="WalSaturationFlushLatencyThreshold"/> before the
    /// classifier escalates the tree to
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/> via
    /// the flush-latency branch. Defaults to
    /// <see cref="DefaultWalSaturationFlushLatencySampleWindows"/> (3),
    /// which at the default <see cref="WalSaturationSampleInterval"/>
    /// (200 ms) means the trip must persist for 600 ms before the
    /// regime escalates - long enough to suppress single-shot
    /// flush-latency spikes (GC pauses, transient transport hiccups)
    /// while still leading the writer-side
    /// <see cref="WalAppendDispatchTimeout"/> by an order of magnitude.
    /// <para>
    /// Has no effect when
    /// <see cref="WalSaturationFlushLatencyThreshold"/> is <c>null</c>
    /// (the flush-latency input is disabled entirely). When the
    /// threshold is set, the classifier maintains a per-tree counter
    /// that increments on every sampler tick whose per-window flush-
    /// latency trip delta is non-zero, and resets to zero on every
    /// tick whose delta is zero. The Saturated escalation fires when
    /// the counter reaches this value. Must be greater than or equal
    /// to 1.
    /// </para>
    /// </summary>
    public int WalSaturationFlushLatencySampleWindows { get; set; } = DefaultWalSaturationFlushLatencySampleWindows;

    /// <summary>Default value for <see cref="WalSaturationFlushLatencySampleWindows"/> (3).</summary>
    public const int DefaultWalSaturationFlushLatencySampleWindows = 3;

    /// <summary>
    /// WAL saturation input that escalates a tree to
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/> when the
    /// slowest of its fresh WAL consumers falls more than this far behind the
    /// WAL head - the direct "the materialiser is not keeping up with the
    /// write rate" surface that the indirect admission-depth and flush-latency
    /// inputs only approximate. The saturation sampler measures the lag each
    /// tick as the age of the oldest unread offset, using local append times
    /// and inclusive per-partition checkpoints in the in-memory cursor registry.
    /// Mutation HLCs are never used, so old-stamped reaps and merges cannot
    /// manufacture lag. Append history is bounded; gaps after restart, remote
    /// appends or eviction produce a warning and only an observed lower bound,
    /// with no metric sample for a wholly unknown age. Cold consumers and those
    /// that have never reported a real cursor are excluded. Because the measure is
    /// a pure lag-plane classifier input, it applies
    /// <see cref="WalDrainLagConsumerFreshness"/> before reading the minimum so
    /// a cold leaf that remains registered for WAL GC safety cannot hold a live
    /// tree throttled forever. Once the live level stays above this threshold for
    /// <see cref="WalSaturationMaterialiserLagSampleWindows"/> consecutive
    /// sampler windows the tree is held at Throttled.
    /// <para>
    /// This is the back-pressure surface that protects a downstream
    /// replication receiver. When a write burst outruns the materialiser drain
    /// the resulting Throttled state flows automatically through
    /// <c>IWalSaturationSignal</c> to the replication receiver flow-control
    /// policy (which drip-feeds and pauses the upstream sender) and to the
    /// writer admission path (which rides its natural bounded-semaphore
    /// back-pressure) - so a modest burst slows the producers rather than
    /// pegging every silo before the drain catches up. Throttled is a pure
    /// back-off: unlike the acute dispatch-timeout, provider-failure, and
    /// flush-latency inputs the drain-lag input never escalates to Saturated
    /// and so never trips the admission gate's
    /// <c>LatticeSaturatedException</c> fast-fail - a sustained drain lag
    /// slows callers, it does not fault them.
    /// </para>
    /// <para>
    /// Defaults to <see cref="DefaultWalSaturationMaterialiserLagThreshold"/>
    /// (30 seconds); set to <c>null</c> to disable the input entirely (the
    /// classifier then ignores drain lag and skips the WAL-head read). A
    /// block pin (a never-checkpointed leaf, which disables the cursor trim
    /// branch) is not treated as lag and never trips this input. The registered
    /// options validator rejects a non-positive value when the option is set.
    /// The level observation refreshes at
    /// <see cref="WalSaturationSampleInterval"/>, so the input engages without
    /// waiting for a WAL GC pass.
    /// </para>
    /// </summary>
    public TimeSpan? WalSaturationMaterialiserLagThreshold { get; set; } = DefaultWalSaturationMaterialiserLagThreshold;

    /// <summary>Default value for <see cref="WalSaturationMaterialiserLagThreshold"/> (30 seconds).</summary>
    public static readonly TimeSpan DefaultWalSaturationMaterialiserLagThreshold = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Number of consecutive saturation-sampler windows during which a tree's
    /// materialiser drain lag (see
    /// <see cref="WalSaturationMaterialiserLagThreshold"/>) must stay above
    /// <see cref="WalSaturationMaterialiserLagThreshold"/> before the
    /// saturation classifier holds the tree at
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/> via the
    /// drain-lag branch. Defaults to
    /// <see cref="DefaultWalSaturationMaterialiserLagSampleWindows"/> (3),
    /// mirroring the flush-latency input so a single sampler tick cannot flip
    /// the regime. Has no effect when
    /// <see cref="WalSaturationMaterialiserLagThreshold"/> is <c>null</c>. Must
    /// be greater than or equal to 1.
    /// </summary>
    public int WalSaturationMaterialiserLagSampleWindows { get; set; } = DefaultWalSaturationMaterialiserLagSampleWindows;

    /// <summary>Default value for <see cref="WalSaturationMaterialiserLagSampleWindows"/> (3).</summary>
    public const int DefaultWalSaturationMaterialiserLagSampleWindows = 3;

    /// <summary>
    /// Freshness window applied to WAL cursor reports before they can
    /// contribute to the materialiser drain-lag classifier input. A registered
    /// consumer whose most recent report is older than this window is excluded
    /// from the lag-plane minimum, while remaining fully registered for
    /// <see cref="IWalCursorRegistry.GetMinCursorAsync(string, System.Threading.CancellationToken)"/>
    /// and therefore still pinning the WAL GC trim floor.
    /// <para>
    /// This split is deliberate. A routinely deactivated leaf must not be
    /// deregistered or aged out of the registry, because the trim floor needs
    /// its cursor when that activation later replays. The saturation classifier
    /// gates only <see cref="WalThrottledAdmissionPace"/>, a pure advisory
    /// pacing delay, so excluding cold consumers here cannot permit trimming or
    /// data loss. It only prevents an idle leaf inside a live tree from holding
    /// the tree permanently <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>.
    /// </para>
    /// <para>
    /// Offset-aware consumers are judged on report age: their checkpoints cover
    /// the entire partition, including entries outside a leaf's key range.
    /// For legacy HLC queries, the same window judges a leaf materialiser's <b>position</b>
    /// (issue #3131): a leaf whose cursor has not advanced within the window
    /// (<see cref="WalCursorSnapshot.CursorAdvancedAtTicks"/>) and whose cursor
    /// itself predates the window is excluded even when its report is fresh. A
    /// leaf's cursor covers only its own key range while the WAL head is
    /// tree-wide, and a leaf re-reports its persisted position on every
    /// activation, so a leaf whose range received no writes would otherwise read
    /// as phantom lag. Tree-wide consumers are judged on report age alone.
    /// </para>
    /// <para>
    /// Defaults to <see cref="DefaultWalDrainLagConsumerFreshness"/> (5
    /// minutes), which is 1,500 times the default
    /// <see cref="WalSaturationSampleInterval"/> of 200 milliseconds. That is
    /// comfortably wider than sampler jitter and brief scheduler stalls while
    /// still bounded enough to exclude leaf cursors that have gone cold for
    /// operationally meaningful time. Set to <see cref="System.TimeSpan.Zero"/>
    /// to disable the freshness exclusion and restore the historical
    /// all-consumers lag-plane behaviour. The registered options validator
    /// rejects negative values.
    /// </para>
    /// </summary>
    public TimeSpan WalDrainLagConsumerFreshness { get; set; } = DefaultWalDrainLagConsumerFreshness;

    /// <summary>Default value for <see cref="WalDrainLagConsumerFreshness"/> (5 minutes).</summary>
    public static readonly TimeSpan DefaultWalDrainLagConsumerFreshness = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Minimum interval between repeat drain-lag holder warnings while a tree stays
    /// above <see cref="WalSaturationMaterialiserLagThreshold"/>. Defaults to ten
    /// minutes; <see langword="null"/> keeps edge-only logging. Each observation
    /// names up to three eligible consumers with the oldest unread appends, outside metrics.
    /// Recovery clears the per-tree interval so a new crossing logs immediately.
    /// Read from the global (unnamed) options on each sampler tick; per-tree
    /// overrides do not apply. Must be positive when set.
    /// </summary>
    public TimeSpan? WalDrainLagHolderLogInterval { get; set; } = DefaultWalDrainLagHolderLogInterval;

    /// <summary>Default value for <see cref="WalDrainLagHolderLogInterval"/> (10 minutes).</summary>
    public static readonly TimeSpan DefaultWalDrainLagHolderLogInterval = TimeSpan.FromMinutes(10);

    /// <summary>
    /// WAL saturation input that escalates a tree to
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/> when writes to
    /// its <b>durable</b> leaf-materialiser pin store take longer than this, or
    /// fault outright.
    /// <para>
    /// This is the only materialiser input measured against durable storage.
    /// Every other one - including
    /// <see cref="WalSaturationMaterialiserLagThreshold"/> - is derived from the
    /// process-local in-memory cursor registry, which keeps advancing at full
    /// fidelity even while the durable pin store has stopped accepting writes.
    /// That gap is issue #2015, and it is why the signal read Healthy
    /// throughout issue #2012: the retention floor had stalled, the WAL was
    /// growing without bound, and nothing in the classifier was looking at the
    /// store that had stalled. The measurement is taken caller-side, in the
    /// reporting silo, because a pin activation lives on one silo while the
    /// leaves reporting into it are spread across the cluster.
    /// </para>
    /// <para>
    /// Like the drain-lag input this drives Throttled and never Saturated. A pin
    /// store falling behind is a retention-floor maintenance problem: the
    /// correct response is to slow producers so the store can catch up, not to
    /// engage the writer admission gate's
    /// <c>LatticeSaturatedException</c> fast-fail, which would convert a
    /// background durability lag into user-visible write failures and make an
    /// incident of the #2012 shape strictly worse.
    /// </para>
    /// <para>
    /// Defaults to <c>null</c> (the input is disabled and no trips are
    /// recorded), matching
    /// <see cref="WalSaturationFlushLatencyThreshold"/>, so enabling it is an
    /// explicit operator decision on an existing deployment. The registered
    /// options validator rejects a non-positive value when the option is set.
    /// </para>
    /// </summary>
    public TimeSpan? WalSaturationMaterialiserPinLatencyThreshold { get; set; }

    /// <summary>
    /// Number of consecutive saturation-sampler windows in which a tree must
    /// record at least one durable pin write over
    /// <see cref="WalSaturationMaterialiserPinLatencyThreshold"/> before the
    /// classifier holds it at
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>. Defaults to
    /// <see cref="DefaultWalSaturationMaterialiserPinLatencySampleWindows"/>
    /// (3), mirroring the flush-latency and drain-lag inputs so a single slow
    /// write cannot flip the regime. Has no effect when
    /// <see cref="WalSaturationMaterialiserPinLatencyThreshold"/> is
    /// <c>null</c>. Must be greater than or equal to 1.
    /// </summary>
    public int WalSaturationMaterialiserPinLatencySampleWindows { get; set; } =
        DefaultWalSaturationMaterialiserPinLatencySampleWindows;

    /// <summary>Default value for <see cref="WalSaturationMaterialiserPinLatencySampleWindows"/> (3).</summary>
    public const int DefaultWalSaturationMaterialiserPinLatencySampleWindows = 3;

    /// <summary>
    /// Wall-clock budget the WAL writer admission gate
    /// (<c>PartitionTracker.AcquireAsync</c>) spends parked on
    /// <see cref="Orleans.Lattice.IWalSaturationSignal.WaitForHealthyAsync(string, System.Threading.CancellationToken)"/>
    /// before refusing a dispatch with
    /// <see cref="Orleans.Lattice.LatticeSaturatedException"/> when
    /// the per-tree saturation signal reports
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>.
    /// Closes the pre-FX consumer-coverage gap where the writer
    /// admission semaphore was signal-blind: under the storage-account
    /// 409-Conflict regime the saturation classifier raised
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// many times before the first observable failure, but every new
    /// dispatch still admitted into the semaphore and parked at the
    /// cap, taking the full
    /// <see cref="WalAppendDispatchTimeout"/> to surface as
    /// <see cref="System.TimeoutException"/> instead of the configured
    /// shorter budget.
    /// <para>
    /// <b>Mechanics.</b> Before each
    /// <see cref="System.Threading.SemaphoreSlim.WaitAsync(System.Threading.CancellationToken)"/>
    /// on the admission semaphore, the tracker calls
    /// <see cref="Orleans.Lattice.IWalSaturationSignal.GetCurrentState(string)"/>.
    /// On <see cref="Orleans.Lattice.WalSaturationState.Healthy"/> /
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>
    /// the check is a single concurrent-dictionary lookup and the
    /// caller proceeds directly into the semaphore (no allocation,
    /// no extra await). On <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// the tracker awaits
    /// <see cref="Orleans.Lattice.IWalSaturationSignal.WaitForHealthyAsync(string, System.Threading.CancellationToken)"/>
    /// bounded by this budget; if the signal recovers within the
    /// budget the caller proceeds into the semaphore as normal, if
    /// the budget expires with the tree still
    /// <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// the tracker throws
    /// <see cref="Orleans.Lattice.LatticeSaturatedException"/> with
    /// the originating tree id, so the caller can detect the
    /// saturation regime via a single <see langword="is"/> check
    /// instead of waiting out the full
    /// <see cref="WalAppendDispatchTimeout"/>.
    /// </para>
    /// <para>
    /// <b>Sizing rule.</b> The budget should be shorter than
    /// <see cref="WalAppendDispatchTimeout"/> (so the saturation
    /// refusal wins over the dispatch timeout) and longer than one
    /// <see cref="WalSaturationSampleInterval"/> (so a transient
    /// classifier flap does not surface as a refusal). The default
    /// (<see cref="DefaultWalAdmissionSaturationWaitBudget"/>,
    /// 5 seconds) leaves
    /// <see cref="WalAppendDispatchTimeout"/>'s 30-second default
    /// as a strict outer bound and gives the storage account a
    /// realistic recovery window for the canonical 409-Conflict
    /// burst (typical recovery 1-3 seconds once offered load drops).
    /// </para>
    /// <para>
    /// Set to <see cref="System.TimeSpan.Zero"/> to disable the
    /// admission-gate saturation check entirely (the historical
    /// pre-admission-gate behaviour; the gate falls through directly to
    /// <see cref="System.Threading.SemaphoreSlim.WaitAsync(System.Threading.CancellationToken)"/>
    /// regardless of the saturation signal). Set to
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> to
    /// wait forever on
    /// <see cref="Orleans.Lattice.IWalSaturationSignal.WaitForHealthyAsync(string, System.Threading.CancellationToken)"/>;
    /// the registered options validator rejects any other negative
    /// value at first-resolve time.
    /// </para>
    /// </summary>
    public TimeSpan WalAdmissionSaturationWaitBudget { get; set; } = DefaultWalAdmissionSaturationWaitBudget;

    /// <summary>Default value for <see cref="WalAdmissionSaturationWaitBudget"/> (5 seconds).</summary>
    public static readonly TimeSpan DefaultWalAdmissionSaturationWaitBudget = TimeSpan.FromSeconds(5);

    /// <summary>
    /// (#3348) The total time one <em>top-level call</em> may spend waiting at
    /// the WAL admission saturation gate, across every append it makes and
    /// every retry layer it passes through.
    /// <para>
    /// <see cref="WalAdmissionSaturationWaitBudget"/> bounds a <em>single</em>
    /// wait. It does not bound a call, because the write path holds three
    /// nested retry layers - <c>LatticeGrain.RetryOnStaleRoutingAsync</c>,
    /// <c>ShardActivationRetry.RunAsync</c> and
    /// <c>ShardRootGrain.DispatchLeafBatchWithRetryAsync</c> - and each
    /// re-dispatch opened a fresh wait. A 5-second budget therefore multiplied
    /// into observed 90-second branches, and because
    /// <c>LatticeGrain.SetManyAsync</c> awaits every shard, one such branch was
    /// paid by the whole batch.
    /// </para>
    /// <para>
    /// When this budget is finite the gate charges each wait against the
    /// enclosing call's remaining share and refuses immediately once it is
    /// spent, so the nested layers share one budget instead of each buying
    /// their own. The per-append
    /// <see cref="WalAdmissionSaturationWaitBudget"/> still applies to each
    /// individual wait; the effective bound is the lesser of the two.
    /// </para>
    /// <para>
    /// <b>The default is 15 seconds (#3390), three times the 5-second
    /// <see cref="WalAdmissionSaturationWaitBudget"/> default.</b> Below 1x it
    /// would pre-empt the per-append budget entirely; far above 3x it stops
    /// discriminating, because the worst multiplication logged in #3348 was
    /// roughly 2x. It also stays below <see cref="DefaultSetManyFanOutBudget"/>,
    /// so a batch whose branches are stuck at the gate surfaces as a WAL
    /// admission refusal naming the real seam rather than as a fan-out expiry.
    /// Before 10.0 the default was
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/>; set that value
    /// to retain the previous unbounded behaviour. A call held under sustained
    /// saturation now surfaces
    /// <see cref="Orleans.Lattice.LatticeSaturatedException"/> after the
    /// allowance rather than accumulating multi-minute latency.
    /// </para>
    /// <para>
    /// Set to <see cref="System.TimeSpan.Zero"/> to refuse at the gate without
    /// waiting at all. The registered options validator rejects any negative
    /// value other than
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/>.
    /// </para>
    /// </summary>
    public TimeSpan WalAdmissionSaturationCallBudget { get; set; } = DefaultWalAdmissionSaturationCallBudget;

    /// <summary>
    /// Default value for <see cref="WalAdmissionSaturationCallBudget"/>
    /// (15 seconds; <see cref="System.Threading.Timeout.InfiniteTimeSpan"/>
    /// before 10.0).
    /// </summary>
    public static readonly TimeSpan DefaultWalAdmissionSaturationCallBudget = TimeSpan.FromSeconds(15);

    /// <summary>
    /// How long a batch write's per-shard fan-out may run before the call is
    /// refused with a <see cref="LatticeSaturatedException"/> carrying
    /// <see cref="LatticeSaturationSource.SetManyFanOut"/>.
    /// <para>
    /// <b>What it bounds, and why the bound is needed.</b> A scatter-gather
    /// fan-out that awaits every branch pays the <em>slowest</em> branch rather
    /// than the typical one, so its duration tracks the branch
    /// p(1 - 1/N) quantile. Issue #3348 measured a cluster where that
    /// distribution split rather than shifted: going from four silos to eight,
    /// the per-branch median <em>improved</em> 7.7x to 386 ms while the 99th
    /// percentile degraded 11x to 94 s, and the fan-out duration followed the
    /// tail. Adding hosts made the cluster slower in absolute terms even though
    /// nothing downstream had got slower. Without this bound the only limit on
    /// a batch write is the slowest branch, which is unbounded.
    /// </para>
    /// <para>
    /// <b>The default is finite (30 seconds) from 10.0 (#3386).</b> Before
    /// 10.0 it was <see cref="System.Threading.Timeout.InfiniteTimeSpan"/>,
    /// because an unbounded scatter-gather fan-out is the defect rather than
    /// the contract. A caller whose batch legitimately fans out for longer than
    /// the budget now receives <see cref="LatticeSaturatedException"/> where it
    /// previously blocked and then succeeded; set
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> to retain the
    /// previous behaviour.
    /// </para>
    /// <para>
    /// <b>Sizing rule.</b> A finite budget should exceed the fan-out duration
    /// of a healthy cluster at the widest shard count in use, so it never
    /// fires in the regime it is not meant to police, and should sit below the
    /// caller's own patience. Thirty seconds is the value the measurements in
    /// #3348 support: a healthy four-silo fan-out there completed in ~6.0 s
    /// with a 8.6 s branch p99, comfortably inside the budget, while the
    /// collapsed eight-silo fan-out averaged 80.2 s and is capped by it. It
    /// also matches <see cref="WalAppendDispatchTimeout"/>'s 30-second
    /// default, so a fan-out branch may not outlive the outer bound on the
    /// single WAL dispatch it is waiting for. Re-measure for your own cluster
    /// rather than porting that figure blindly.
    /// </para>
    /// <para>
    /// <b>This refusal rolls nothing back.</b> A batch write is not atomic
    /// across shards, so branches that already committed stay committed and
    /// branches still in flight are left running rather than cancelled. The
    /// durable outcome is therefore identical to the one an unbounded wait
    /// would have produced; the budget changes when the caller learns, not what
    /// is written. Callers that need all-or-nothing semantics across shards
    /// must account for this option too: the atomic-write saga dispatches its
    /// batched shard writes through <c>SetManyAsync</c>, so a breached budget
    /// surfaces as <see cref="LatticeSaturatedException"/> with source
    /// <see cref="LatticeSaturationSource.AtomicWriteSaga"/> and leaves the
    /// saga resumable on the caller's retry with the same operation id.
    /// </para>
    /// <para>
    /// <b>It also bounds the wait before a batch is sent again.</b> When a
    /// shard refuses its part because the shard has moved or is not ready, the
    /// call sends the whole batch again, but only once every branch of the
    /// refused attempt has ended (issue #7093). If they do not end within what
    /// is left of this budget, the call is refused. Each attempt has the full
    /// budget.
    /// </para>
    /// <para>
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> means every
    /// branch is awaited however long it takes. The registered
    /// options validator rejects zero and any other negative value: zero would
    /// refuse every fan-out immediately, which is never a useful configuration
    /// and is far more likely to be a mistake.
    /// </para>
    /// </summary>
    public TimeSpan SetManyFanOutBudget { get; set; } = DefaultSetManyFanOutBudget;

    /// <summary>
    /// Default value for <see cref="SetManyFanOutBudget"/>
    /// (30 seconds; <see cref="System.Threading.Timeout.InfiniteTimeSpan"/>
    /// before 10.0). Matches <see cref="WalAppendDispatchTimeout"/>.
    /// </summary>
    public static readonly TimeSpan DefaultSetManyFanOutBudget = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Wall-clock budget for the <b>whole</b> measured batched-write envelope. The
    /// clock starts after argument validation, admission, authorization and write
    /// interception, at the same stamp as <c>orleans.lattice.set_many.duration</c>;
    /// it covers <c>gate</c>, <c>route</c>, <c>bucket</c> and <c>fanout</c>.
    /// <para>
    /// <b>What it bounds that <see cref="SetManyFanOutBudget"/> cannot.</b> A
    /// per-stage budget can only ever observe one stage, so it is blind to a
    /// breach that no single stage causes. Issue #2685 measured exactly that: a
    /// <c>gate</c> of 4,108.96 ms and a <c>fanout</c> of 26,709.17 ms summing to
    /// 30,818 ms against a 30,000 ms Orleans response timeout, with neither
    /// stage breaching alone. A fan-out budget sized for the fan-out - 30
    /// seconds is the figure #3348 supports - never fires at 26.7 s, so the
    /// caller is handed an anonymous <see cref="TimeoutException"/> naming
    /// nothing. This budget is armed against the running total, which is the
    /// only quantity that moves when stages sum.
    /// </para>
    /// <para>
    /// <b>It composes with <see cref="SetManyFanOutBudget"/> rather than
    /// replacing it.</b> The fan-out waits for the narrower of the two, so a
    /// deployment that sets both keeps its per-fan-out ceiling and additionally
    /// stops the fan-out being granted a fresh full window by a call that has
    /// already spent most of the caller's patience upstream. Setting only this
    /// one is the simpler configuration and is what the sizing rule below
    /// assumes.
    /// </para>
    /// <para>
    /// <b>The default is unbounded, and the bound is opt-in</b>, matching
    /// <see cref="SetManyFanOutBudget"/>. <see cref="DefaultSetManyEnvelopeBudget"/>
    /// is <see cref="System.Threading.Timeout.InfiniteTimeSpan"/>, which is
    /// exactly the historical behaviour, so upgrading an existing deployment
    /// changes nothing and no conforming caller can regress.
    /// </para>
    /// <para>
    /// <b>Sizing rule.</b> Set it <em>below</em> the response timeout that
    /// governs the call - the silo's <c>SiloMessagingOptions.ResponseTimeout</c>
    /// for a silo-to-silo write, or the client's
    /// <c>ClientMessagingOptions.ResponseTimeout</c> for an external one - with
    /// enough margin that the refusal is built and marshalled back while the
    /// caller is still listening. Above that deadline it is dead configuration:
    /// the caller's own RPC deadline expires first and it sees a generic Orleans
    /// timeout instead of the attributed refusal, which is the very outcome this
    /// exists to replace. Against the 30-second Orleans default, 25 seconds
    /// leaves a 5-second margin, mirroring
    /// <see cref="DefaultMaxScanPageStallHeadroom"/>.
    /// </para>
    /// <para>
    /// <b>This refusal rolls nothing back</b>, on exactly the terms
    /// <see cref="SetManyFanOutBudget"/> documents. A batch write is not atomic
    /// across shards; branches that already committed stay committed and
    /// branches still in flight are left running rather than cancelled, so the
    /// durable outcome is the one an unbounded wait would have produced. The
    /// budget is enforced on the fan-out wait; the post-commit event-publication
    /// stage is outside it. Callers needing all-or-nothing semantics must account
    /// for this budget too: the atomic-write saga dispatches batched shard writes
    /// through <c>SetManyAsync</c>, so a breached budget surfaces as
    /// <see cref="LatticeSaturatedException"/> with source
    /// <see cref="LatticeSaturationSource.AtomicWriteSaga"/> and leaves the saga
    /// resumable on the caller's retry with the same operation id.
    /// </para>
    /// <para>
    /// <see cref="System.Threading.Timeout.InfiniteTimeSpan"/> is the default
    /// and means the envelope is unbounded. The registered options validator
    /// rejects zero and any other negative value: zero would refuse every batch
    /// write immediately, which is never a useful configuration and is far more
    /// likely to be a mistake.
    /// </para>
    /// </summary>
    public TimeSpan SetManyEnvelopeBudget { get; set; } = DefaultSetManyEnvelopeBudget;

    /// <summary>
    /// Default value for <see cref="SetManyEnvelopeBudget"/>
    /// (<see cref="System.Threading.Timeout.InfiniteTimeSpan"/> - the batched
    /// write envelope is unbounded unless a finite budget is configured).
    /// </summary>
    public static readonly TimeSpan DefaultSetManyEnvelopeBudget = Timeout.InfiniteTimeSpan;

    /// <summary>
    /// Per-append pacing delay the WAL writer applies on the local admission
    /// path while the per-tree saturation signal reports
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/>. This is what
    /// gives the drain-lag (and any other Throttled-mapped) back-pressure input
    /// teeth on the single-silo local-write path, where there is no remote
    /// replication sender to drip-feed and the
    /// <see cref="WalAdmissionSaturationWaitBudget"/> gate (Saturated-only)
    /// never engages. Before each dispatch admits into the per-partition
    /// admission semaphore the writer reads the signal once; on
    /// <see cref="Orleans.Lattice.WalSaturationState.Throttled"/> it awaits a
    /// single bounded <see cref="System.Threading.Tasks.Task.Delay(System.TimeSpan, System.Threading.CancellationToken)"/>
    /// of this duration, pacing the local producer so the materialiser drain can
    /// catch up. It is a pure back-off: it never throws, and it never escalates
    /// to <see cref="Orleans.Lattice.LatticeSaturatedException"/> - a Throttled
    /// tree slows callers, it does not fault them.
    /// <para>
    /// <b>Fast paths.</b> No-op when no saturation signal is registered
    /// (single-node / unit-test writers). No-op when the signal reports
    /// <see cref="Orleans.Lattice.WalSaturationState.Healthy"/> (a single
    /// concurrent-dictionary lookup, no await). No-op when set to
    /// <see cref="System.TimeSpan.Zero"/> (the operator opted out of local
    /// pacing). On <see cref="Orleans.Lattice.WalSaturationState.Saturated"/>
    /// the separate admission gate already governs the dispatch, so the pace is
    /// skipped to avoid double-charging the caller.
    /// </para>
    /// <para>
    /// Defaults to <see cref="DefaultWalThrottledAdmissionPace"/> (25
    /// milliseconds), enabled out of the box so the local write path obeys the
    /// signal by default. The registered options validator rejects a negative
    /// value at first-resolve time.
    /// </para>
    /// </summary>
    public TimeSpan WalThrottledAdmissionPace { get; set; } = DefaultWalThrottledAdmissionPace;

    /// <summary>Default value for <see cref="WalThrottledAdmissionPace"/> (25 milliseconds).</summary>
    public static readonly TimeSpan DefaultWalThrottledAdmissionPace = TimeSpan.FromMilliseconds(25);

    /// <summary>
    /// How far a replicated tree's per-partition WAL clock floor trails the
    /// partition's wall clock (issue #4586). A replication shipper reading a
    /// partition raises the partition's durable floor to at most
    /// <c>now - ReplicationClockFloorLag</c>, and from then on the partition
    /// refuses a freshly authored local write whose HLC stamp is below the
    /// floor. That is what lets the shipper publish a low watermark that is
    /// downward-closed: every write of this cluster below it has already been
    /// acknowledged by the peer, so a receiver can decide a causal dependency
    /// without waiting for the exact write it names.
    /// <para>
    /// A refused single-key write is re-stamped and retried in the same grain
    /// turn, so a caller only observes a refusal when a stamp could not be
    /// renewed: a write carrying a caller-supplied
    /// <see cref="LatticeIdempotencyKey"/> fails with
    /// <see cref="LatticeIdempotencyKeyExpiredException"/> once the key is older
    /// than this lag, and a multi-key batch fails with a transient error its
    /// caller retries. A larger value widens the window an idempotency key stays
    /// usable for and tolerates more clock skew between silos; a smaller one
    /// lets a receiver release a dependent whose exact dependency it no longer
    /// remembers sooner. Trees that are not replicated never advance their
    /// floor, so the lag has no effect on them.
    /// </para>
    /// <para>
    /// Defaults to <see cref="DefaultReplicationClockFloorLag"/> (60 seconds).
    /// The registered options validator rejects a value below one second or
    /// above one day.
    /// </para>
    /// </summary>
    public TimeSpan ReplicationClockFloorLag { get; set; } = DefaultReplicationClockFloorLag;

    /// <summary>Default value for <see cref="ReplicationClockFloorLag"/> (60 seconds).</summary>
    public static readonly TimeSpan DefaultReplicationClockFloorLag = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Optional caller-controlled retry policy applied at the boundary
    /// of the single-key and range <see cref="ILattice"/> mutations -
    /// <c>SetAsync</c> (with and without a TTL), <c>SetIfVersionAsync</c>,
    /// <c>GetOrSetAsync</c>, <c>DeleteAsync</c>, <c>ApplyCrdtDeltaAsync</c>,
    /// <c>DeleteRangeAsync</c>, and <c>DeleteRangeWherePredicateAsync</c>.
    /// The batch, atomic, and bulk-load paths never enter the policy. When
    /// <c>null</c> (the default), the library preserves today's
    /// throw-and-revert contract: a failed grain write surfaces
    /// verbatim to the caller and the grain's in-memory state is
    /// reverted to match disk. When set, the policy re-runs the
    /// caller's mutation under the same ambient
    /// <see cref="LatticeIdempotencyContext"/> scope - which the
    /// caller must have entered explicitly - for the policy's
    /// budget; on exhaustion the original failure is surfaced
    /// verbatim. Retry is therefore strictly opt-in at two layers
    /// (policy registration + idempotency-key scope) so the library's
    /// default behaviour is bit-identical to the pre-feature shape.
    /// </summary>
    public ILatticeRetryPolicy? RetryPolicy { get; set; }

    /// <summary>
    /// Maximum number of donor entries the online shard-consolidation
    /// coordinator accumulates in a single
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.MergeManyAsync"/>
    /// call to the survivor shard during drain. Larger values reduce per-call
    /// overhead; smaller values bound peak memory on the coordinator silo and
    /// the size of the Orleans grain message. Each call has to answer within the
    /// grain-call timeout, and the last step of a merge starts again from its first
    /// row if one does not, so on slow storage a smaller value lets a merge finish
    /// that a larger one repeats without end. The drain is idempotent under
    /// any chunking - re-running converges via CRDT LWW - so this is purely a
    /// cost knob and never a correctness input.
    /// </summary>
    public int ConsolidationDrainBatchSize { get; set; } = DefaultConsolidationDrainBatchSize;

    /// <summary>Default value for <see cref="ConsolidationDrainBatchSize"/> (128 entries).</summary>
    public const int DefaultConsolidationDrainBatchSize = 128;

    /// <summary>
    /// Maximum number of donor leaves the online shard-consolidation
    /// coordinator visits in a single background pass before persisting its
    /// resume cursor and yielding.
    /// <para>
    /// This is what turns consolidating a thousand-leaf donor from one
    /// unbounded stall into steady background work: each pass does a bounded
    /// amount of drain, records where it got to, and lets the next timer tick
    /// continue. It also bounds the blast radius of an interruption, because a
    /// crash resumes from the persisted cursor instead of restarting the
    /// sweep. Set higher to consolidate faster at the cost of longer
    /// individual turns on the donor's leaves.
    /// </para>
    /// </summary>
    public int ConsolidationDrainLeavesPerPass { get; set; } = DefaultConsolidationDrainLeavesPerPass;

    /// <summary>Default value for <see cref="ConsolidationDrainLeavesPerPass"/> (16 leaves).</summary>
    public const int DefaultConsolidationDrainLeavesPerPass = 16;

    /// <summary>
    /// Maximum number of online shard consolidations a driver may run
    /// concurrently against a single tree.
    /// <para>
    /// Each consolidation drains a whole donor shard into its neighbour, so
    /// running many at once turns a background repair into a foreground load
    /// spike on exactly the busy deployment consolidation exists to heal. The
    /// conservative default of 1 makes healing a steady trickle; a driver that
    /// has measured headroom can raise it. Consolidations of overlapping
    /// donor/survivor pairs are refused regardless of this value.
    /// </para>
    /// <para>
    /// <b>Set to <c>0</c> to admit no consolidation at all.</b> That is the
    /// supported way to switch automated shard healing off without removing
    /// the driver, and it is a legal value rather than a rejected one. A
    /// negative value is rejected at startup by
    /// <c>LatticeOptionsValidator</c>. This cap is enforced by the healing
    /// driver that schedules folds, not by the consolidation coordinator
    /// itself, which owns only the correctness of a single fold.
    /// </para>
    /// </summary>
    public int MaxConcurrentShardConsolidations { get; set; } = DefaultMaxConcurrentShardConsolidations;

    /// <summary>Default value for <see cref="MaxConcurrentShardConsolidations"/> (1).</summary>
    public const int DefaultMaxConcurrentShardConsolidations = 1;

    /// <summary>
    /// Whether the per-tree automatic over-split healing orchestrator runs.
    /// <b>This is the kill switch for automatic shard healing</b>, on by
    /// default so an existing deployment whose trees were shattered by an
    /// over-eager splitter repairs itself with no operator action.
    /// <para>
    /// Set to <c>false</c> to stop healing specifically, without disabling
    /// adaptive splitting and without reverting the image. Turning it off
    /// leaves any in-flight fold to finish on its own coordinator - a fold is
    /// resumable and idempotent, so nothing is stranded - and simply stops new
    /// folds being admitted. Turning it back on resumes healing from whatever
    /// shape the tree is in.
    /// </para>
    /// <para>
    /// The related <see cref="MaxConcurrentShardConsolidations"/> set to
    /// <c>0</c> also admits nothing, but keeps the observer running so the
    /// tree's healing backlog is still published. Use this switch to stop the
    /// mechanism, and that one to pause admission while still watching.
    /// </para>
    /// </summary>
    public bool ShardHealingEnabled { get; set; } = DefaultShardHealingEnabled;

    /// <summary>Default value for <see cref="ShardHealingEnabled"/> (<c>true</c>).</summary>
    public const bool DefaultShardHealingEnabled = true;

    /// <summary>
    /// How often the healing orchestrator observes a tree's shape and decides
    /// whether to consolidate.
    /// <para>
    /// This is the cadence that spreads healing out: at most one fold is
    /// admitted per sweep, so the interval - not a burst - sets the pace at
    /// which an over-split tree comes back down. A tree damaged into a
    /// thousand physical shards heals as a steady background trickle rather
    /// than a stampede of concurrent drains. Shorten it to heal faster on a
    /// quiet box; raise <see cref="MaxConcurrentShardConsolidations"/> instead
    /// when the box has measured headroom for parallel folds.
    /// </para>
    /// <para>
    /// Must be strictly positive and at most about 49.7 days
    /// (<c>0xFFFFFFFE</c> milliseconds), the longest period the orchestrator's
    /// grain timer accepts; use <see cref="ShardHealingEnabled"/> to switch
    /// healing off.
    /// </para>
    /// </summary>
    public TimeSpan ShardHealingInterval { get; set; } = DefaultShardHealingInterval;

    /// <summary>Default value for <see cref="ShardHealingInterval"/> (30 seconds).</summary>
    public static readonly TimeSpan DefaultShardHealingInterval = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long the healing orchestrator waits after observing an adaptive
    /// split on a tree before it will consolidate that tree again.
    /// <para>
    /// This is the <em>time-domain</em> half of the hysteresis between the two
    /// control loops. Their skew triggers are already disjoint - splitting at
    /// or above <see cref="HotShardMinSkewRatio"/>, healing at or below
    /// <see cref="HotShardConsolidationSkewRatio"/> - so they cannot both fire
    /// on one sample. This window additionally stops a tree whose skew wanders
    /// across the dead band from alternating between the two over successive
    /// samples: after a split, healing stands off until the tree's shape has
    /// had time to settle at its new shard count.
    /// </para>
    /// <para>
    /// <c>TimeSpan.Zero</c> is legal and disables the window, leaving only the
    /// skew dead band. A negative value is rejected at startup.
    /// </para>
    /// </summary>
    public TimeSpan ShardHealingCooldown { get; set; } = DefaultShardHealingCooldown;

    /// <summary>Default value for <see cref="ShardHealingCooldown"/> (5 minutes).</summary>
    public static readonly TimeSpan DefaultShardHealingCooldown = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The tree's <em>median</em> shard rate, in operations per second, at or
    /// above which automatic healing yields to foreground traffic and admits
    /// no new fold. This is the backpressure signal that keeps healing a
    /// thousand-leaf tree invisible to a user issuing queries.
    /// <para>
    /// The median rather than the sum, deliberately: a summed tree rate scales
    /// with the shard count, so a tree shattered into a thousand near-idle
    /// shards would look like the busiest tree on the box and would never
    /// heal - precisely inverting the intent. The median measures whether the
    /// <em>typical</em> shard is busy, which is what "the tree is serving
    /// foreground traffic" actually means, and it is the same robust statistic
    /// the skew ratio is built from.
    /// </para>
    /// <para>
    /// The default matches <see cref="DefaultHotShardOpsPerSecondThreshold"/>,
    /// so healing yields at exactly the load at which a shard would be
    /// considered hot. <c>0</c> is legal and disables backpressure entirely,
    /// healing regardless of load; a negative or <c>NaN</c> value is rejected
    /// at startup.
    /// </para>
    /// </summary>
    public double ShardHealingBackpressureOpsPerSecond { get; set; } = DefaultShardHealingBackpressureOpsPerSecond;

    /// <summary>Default value for <see cref="ShardHealingBackpressureOpsPerSecond"/> (200 ops/s, matching <see cref="DefaultHotShardOpsPerSecondThreshold"/>).</summary>
    public const double DefaultShardHealingBackpressureOpsPerSecond = DefaultHotShardOpsPerSecondThreshold;

    /// <summary>
    /// The name of the Orleans grain storage provider used by Lattice grains.
    /// Used internally by <see cref="LatticeServiceCollectionExtensions.AddLattice"/>
    /// and exposed for advanced scenarios where callers register storage directly.
    /// </summary>
    public const string StorageProviderName = "lattice";
}
