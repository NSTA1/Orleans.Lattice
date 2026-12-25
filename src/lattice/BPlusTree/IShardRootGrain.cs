using Orleans.Concurrency;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// The root grain for a single shard of a B+ tree.
/// Key format: <c>{treeId}/{shardIndex}</c>.
/// The root grain acts as the entry point for traversal; it may be an internal
/// node or (initially) a leaf node.
/// </summary>
[Alias(TypeAliases.IShardRootGrain)]
internal interface IShardRootGrain : IGrainWithStringKey
{
    /// <summary>
    /// Returns the value for <paramref name="key"/>, or <c>null</c> if absent or tombstoned.
    /// <para>
    /// NOT marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/>: the original U9h-C
    /// attempt to interleave pure reads against in-flight
    /// <see cref="SetManyAsync"/> turns reintroduced a chaos-reshard mid-saga
    /// invariant violation ("key missing mid-chaos"). The reader does multiple
    /// non-atomic reads of <c>state.State.RootNodeId</c> /
    /// <c>state.State.RootIsLeaf</c> / <c>state.State.MovedAwaySlots</c>
    /// across awaits, and an interleaved promotion or move-away publish can
    /// land between them, surfacing as a null return for a key the workload
    /// invariant guarantees must be present.
    /// </para>
    /// </summary>
    Task<byte[]?> GetAsync(string key);

    /// <summary>
    /// Interleavable, optimistic counterpart of <see cref="GetAsync"/> (issue #3474).
    /// Returns the value for <paramref name="key"/> when the read can be validated,
    /// or a result whose <see cref="OptimisticReadResult.IsValidated"/> is <c>false</c>, in
    /// which case the caller MUST repeat the read through the serial
    /// <see cref="GetAsync"/>. The routing gates the serial read enforces (a
    /// rejecting or deleted tree, a retained redirect, a moved-away slot) never
    /// raise here: they surface as a serial retry, so the serial read raises or
    /// settles them against prepared state and the caller's stale-routing retry
    /// loop cannot re-enter this method indefinitely. A leaf fault while routing
    /// was stable propagates unchanged.
    /// <para>
    /// Marked <see cref="AlwaysInterleaveAttribute"/> so concurrent point reads on
    /// one shard root overlap their leaf round trips instead of queueing one per
    /// round trip. This does not reintroduce the U9h-C "key missing mid-chaos"
    /// violation documented on <see cref="GetAsync"/>, because the value is only
    /// returned after validating root routing and, where required, leaf ownership:
    /// </para>
    /// <list type="bullet">
    /// <item>The shard root brackets incoming calls conservatively in a grain-level
    /// filter, except allowlisted reads, diagnostics and point Sets. Point Sets
    /// self-bracket prepare, split-link/promotion and retired-leaf retry work.
    /// Brackets bump a routing epoch at entry and exit. Writers of
    /// <c>RootNodeId</c>, <c>RootIsLeaf</c>, <c>MovedAwaySlots</c>,
    /// <c>SplitInProgress</c>, pending promotion / bulk graft state and the leaf
    /// moved-away seal run inside those brackets. Leaf-level changes that bypass
    /// the shard root are additionally covered by leaf ownership stamps.</item>
    /// <item>The read captures the epoch and checks, in one synchronous block with
    /// no await, that no such call is in flight, that the routing state needs no
    /// prepare work, that no split is in progress and that the key's slot has not
    /// moved away.</item>
    /// <item>The leaf is resolved only from routing tables the serial path already
    /// cached; a cache miss is a serial retry. The read never fetches or publishes a
    /// routing table, so it cannot cache a table a concurrent split has superseded
    /// and misroute later writes.</item>
    /// <item>The read goes to the primary leaf grain, not the stateless-worker leaf
    /// cache the serial path uses. A cache replica activated or refreshed from an
    /// interleaved read during a fold or split can diverge from the shard root's
    /// routing; the primary leaf is the authority for its own moved-away seal and
    /// pending-transaction state.</item>
    /// <item>After the leaf returns, the epoch is compared again. Any change means a
    /// routing mutation overlapped the read, so the value is discarded and a serial
    /// retry is requested.</item>
    /// <item>A present raw reply validates without leaf metadata when no point
    /// write overlapped it. An admission epoch and in-flight count detect even a
    /// write that starts and finishes during the leaf await. Otherwise, or for a
    /// raw miss, a versioned reply must carry the same non-default leaf activation identity
    /// and positive routing generation cached by a serial read. The leaf returns
    /// that proof only with a synchronous observation in its owned key range,
    /// outside topology transitions and awaited transaction visibility checks.
    /// A matching proof validates both values and genuine absences; a null
    /// without it always retries serially. Old-wire replies omit the proof and
    /// cannot validate on this proof-required path.</item>
    /// </list>
    /// <para>
    /// A validated read can linearize at the leaf's synchronous observation.
    /// Concurrent value-only point writes do not invalidate routing, while a
    /// topology change observed before the leaf samples its value prevents
    /// validation against the old ownership stamp.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<OptimisticReadResult> TryGetOptimisticAsync(string key);

    /// <summary>
    /// Returns <c>true</c> if <paramref name="key"/> exists and is live.
    /// <para>
    /// NOT marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the same reason
    /// documented on <see cref="GetAsync"/>: read traversal is composed of
    /// multiple non-atomic shard-root state reads across awaits.
    /// </para>
    /// </summary>
    Task<bool> ExistsAsync(string key);

    /// <summary>
    /// Gets the value and its <see cref="Orleans.Lattice.HybridLogicalClock"/>
    /// version for <paramref name="key"/>. Returns a <see cref="VersionedValue"/>
    /// with <c>null</c> value and zero version when the key is absent or tombstoned.
    /// </summary>
    Task<VersionedValue> GetWithVersionAsync(string key);

    /// <summary>
    /// Returns the values for the given <paramref name="keys"/>, performing a single
    /// tree traversal per distinct leaf and batching reads at each leaf.
    /// Keys that do not exist or are tombstoned are omitted from the result.
    /// <para>
    /// NOT marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the same reason
    /// documented on <see cref="GetAsync"/>: batch read traversal performs
    /// multiple non-atomic reads of shard-root routing state across awaits.
    /// </para>
    /// </summary>
    Task<Dictionary<string, byte[]>> GetManyAsync(List<string> keys);

    /// <summary>
    /// Inserts or updates the value for <paramref name="key"/>.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so point writes aimed
    /// at one shard pipeline instead of queueing behind the write in flight
    /// (issue #812). Without it the call held the activation's non-reentrant
    /// turn across the whole leaf and write-ahead-log round trip, so per-shard
    /// point-write concurrency was one. On the set-point rig (two silos, 4,000
    /// keys/s offered) the shard stage accounted for 257 ms of a 258 ms mean
    /// set, against a 20 ms leaf commit, and quadrupling the shard count raised
    /// throughput by 59%.
    /// </para>
    /// <para>
    /// The write runs the same guards as <see cref="SetManyAsync"/>, which has
    /// interleaved since U9g, and relies on the same invariants listed there:
    /// </para>
    /// <list type="bullet">
    ///   <item>The reject check runs before the traversal, and the post-apply
    ///   split shadow-forward re-reads the split state after the leaf write
    ///   lands. A split phase that advances mid-write is therefore forwarded,
    ///   not lost.</item>
    ///   <item>A leaf split is linked through the per-shard split-link gate with
    ///   a fresh descent (#3523), never against the path captured before the
    ///   leaf call, so concurrent splits cannot orphan a sibling.</item>
    ///   <item>A routing table fetched on a cache miss is published only when
    ///   the routing generation is unchanged since the fetch began.</item>
    ///   <item>Every shard-root state write goes through the per-activation
    ///   write semaphore.</item>
    ///   <item>The optimistic-read call filter still counts this method as a
    ///   routing mutation, so an interleaved read that overlaps it falls back to
    ///   the serial path.</item>
    ///   <item>Point writes do not straddle serial turns. The shard root's call filter
    ///   holds a point write back while a non-interleaved turn is active, and makes
    ///   that turn wait for point writes already in flight, so split and fold phase
    ///   transitions and their authoritative drains still see no write mid-flight.
    ///   Point writes do not wait on each other.</item>
    ///   <item>A point write that reaches an activation which has requested its own
    ///   deactivation is refused with a retriable fault before it touches a leaf.
    ///   Dispatched, it would stall on the leaf's footprint callback into the
    ///   deactivating activation and lose any split carried back on the timed-out
    ///   reply.</item>
    /// </list>
    /// <para>
    /// The U9h-C lesson recorded on <see cref="GetAsync"/> does not carry over.
    /// That defect was a read acting on routing fields it had read at different
    /// times. A write does not act on its routing snapshot beyond delivering the
    /// value to a leaf: the leaf decides the split, the fresh descent decides the
    /// link, and the post-apply forward re-reads the split state.
    /// </para>
    /// <para>
    /// Two concurrent writes to one key, or a point write racing a
    /// non-interleaved single-key call such as <see cref="GetOrSetAsync"/> on the
    /// same key, apply in either order. The owning leaf stamps each write with
    /// its own HLC, so last-writer-wins resolves the race exactly as it does for
    /// two callers racing on different activations.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task SetAsync(string key, byte[] value);

    /// <summary>
    /// Links a split produced by byte-overflow repair during leaf snapshot
    /// capture. The root persists and drains the link intent but leaves donor
    /// acknowledgement to the capturing leaf, which is awaiting this call
    /// from its own activation. It must interleave with root writes: a write
    /// can be waiting on this leaf while capture holds its split gate.
    /// </summary>
    [AlwaysInterleave]
    Task LinkLeafSplitFromCaptureAsync(SplitResult splitResult);

    /// <summary>
    /// Asks the shard root to complete a division of <paramref name="leafId"/>
    /// off the latency of the write that made it due (issue #5847). When the
    /// shard root takes it, it returns <see langword="true"/> once the request is
    /// registered; the root then has the leaf divide
    /// (<see cref="IBPlusLeafGrain.CompleteRequestedDivisionAsync"/>) and links the
    /// result exactly as it links a division a write returns. While a division
    /// runs every serial call on this shard root waits for it, as it waited
    /// for a point write that divided inline, so reads, scans, statistics and topology
    /// operations observe the tree as they did; the shard root lets a waiting serial
    /// call run before it starts another. Idempotent: a request for a leaf
    /// whose division is already pending is absorbed and returns
    /// <see langword="true"/>.
    /// <para>
    /// A request a write makes (<paramref name="requestedByWrite"/>) is declined -
    /// it returns <see langword="false"/> and the write divides inline - for a lone
    /// point writer, while a serial turn is in progress, and while a deactivation is
    /// pending; a batch write's, offered only with
    /// <see cref="LatticeOptions.AsyncBatchLeafSplitCompletion"/> on, is otherwise taken
    /// even with no other write in flight (issue #6942). Any request, including one with no write behind it (the
    /// leaf's re-request after a back-off, or an activation that found an unfinished
    /// division), is declined while the shard root already holds as many divisions
    /// as it will; such a leaf re-requests after a back-off.
    /// </para>
    /// </summary>
    /// <remarks>
    /// <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/>: it is called by
    /// the leaf from inside the write the shard root is awaiting.
    /// </remarks>
    /// <param name="leafId">The leaf to divide.</param>
    /// <param name="requestedByWrite">Whether a write that left the leaf over capacity is making the request.</param>
    /// <returns>Whether the shard root drives the division; when <see langword="false"/> the caller divides inline.</returns>
    [AlwaysInterleave]
    Task<bool> RequestLeafDivisionAsync(GrainId leafId, bool requestedByWrite);

    /// <summary>
    /// Inserts or updates the value for <paramref name="key"/> with an absolute
    /// expiry. The entry is treated as tombstoned on reads once the
    /// current UTC wall clock passes <paramref name="expiresAtTicks"/>.
    /// Pass <c>0</c> for no expiry (equivalent to <see cref="SetAsync(string, byte[])"/>).
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the reasons, and
    /// under the invariants, documented on <see cref="SetAsync(string, byte[])"/>.
    /// The expiry travels with the value to the leaf and through the post-apply
    /// split shadow-forward, so interleaving does not change how it is applied.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task SetAsync(string key, byte[] value, long expiresAtTicks);

    /// <summary>
    /// Returns the raw entry for <paramref name="key"/> - wrapped in an
    /// <see cref="LwwEntry"/> so the Orleans type-alias encoder handles a
    /// single aliased shape rather than a nested
    /// <c>Nullable&lt;LwwValue&lt;byte[]&gt;&gt;</c>. Preserves both the
    /// <see cref="Orleans.Lattice.HybridLogicalClock"/> version
    /// and absolute <c>ExpiresAtTicks</c> ( TTL). Returns <c>null</c>
    /// when the key is absent or tombstoned. Already-expired entries are
    /// returned so callers can introspect expiry metadata; use
    /// <see cref="Orleans.Lattice.Primitives.LwwValue{T}.IsExpired(long)"/> to filter.
    /// </summary>
    Task<LwwEntry?> GetRawEntryAsync(string key);

    /// <summary>
    /// Batched variant of <see cref="GetRawEntryAsync(string)"/>. Returns
    /// the raw entry for every key in <paramref name="keys"/>, with the
    /// result list aligned by index with the input list (so
    /// <c>result[i]</c> corresponds to <c>keys[i]</c>). Group-by-leaf
    /// inside the shard root collapses the per-key fan-out into one
    /// leaf RPC per distinct target leaf, mirroring the
    /// <see cref="GetManyAsync(List{string})"/> traversal pattern.
    /// Per-element semantics match the single-key variant: <c>null</c>
    /// for absent or tombstoned keys; already-expired entries are
    /// returned for caller-side introspection of expiry metadata.
    /// </summary>
    Task<List<LwwEntry?>> GetRawEntriesAsync(List<string> keys);

    /// <summary>
    /// Returns each materialised raw row, including tombstones and expiry metadata,
    /// aligned with <paramref name="keys"/>. An absent row is <c>null</c>.
    /// Consumers deciding from both liveness and version must use this single
    /// observation rather than combine separate row and version reads. Logical
    /// admission over undrained prepares uses <see cref="GetVisibleRawEntriesAsync"/>.
    /// </summary>
    Task<List<LwwEntry?>> GetRawEntriesIncludingTombstonesAsync(List<string> keys);

    /// <summary>
    /// Returns index-aligned logical rows, including tombstones and expiry metadata.
    /// Each leaf resolves values and metadata from the same transaction-decision
    /// view, including committed prepares whose terminals have not drained.
    /// This is row-coherent evidence, not a transaction-atomic multi-leaf snapshot.
    /// Raw prepare capture continues to use <see cref="GetRawEntriesAsync"/>.
    /// </summary>
    Task<List<LwwEntry?>> GetVisibleRawEntriesAsync(List<string> keys);

    /// <summary>
    /// The logically visible last-writer-wins version of every key in
    /// <paramref name="keys"/>, aligned by index: the committed row's HLC,
    /// <b>including a tombstone's</b>, or <see cref="HybridLogicalClock.Zero"/>
    /// when the key holds no row (never written, or its tombstone already
    /// reclaimed). Uses the same group-by-leaf traversal as
    /// <see cref="GetVisibleRawEntriesAsync(List{string})"/>, including committed
    /// prepares whose terminals have not drained. Consumers deciding from both
    /// liveness and version must use that row observation, not independent reads.
    /// </summary>
    Task<List<HybridLogicalClock>> GetRawVersionsAsync(List<string> keys);

    /// <summary>
    /// Sets <paramref name="key"/> to <paramref name="value"/> only if the key does not
    /// already exist (or is tombstoned). Returns the existing value when the key is live,
    /// or <c>null</c> when the write was performed.
    /// </summary>
    Task<byte[]?> GetOrSetAsync(string key, byte[] value);

    /// <summary>
    /// Sets <paramref name="key"/> to <paramref name="value"/> only if the entry's
    /// current <see cref="Orleans.Lattice.HybridLogicalClock"/> matches
    /// <paramref name="expectedVersion"/>. Returns <c>true</c> if the write was applied.
    /// </summary>
    Task<bool> SetIfVersionAsync(string key, byte[] value, HybridLogicalClock expectedVersion);

    /// <summary>
    /// Routes a typed CRDT delta apply for <paramref name="key"/> to the
    /// owning leaf. Returns the <see cref="HybridLogicalClock"/> stamped
    /// on the committed entry. See
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.ApplyCrdtDeltaAsync(string, Orleans.Lattice.LatticeMergeMode, byte[])"/> for the
    /// full apply contract.
    /// </summary>
    Task<HybridLogicalClock> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes);

    /// <summary>
    /// Expiry-carrying overload of
    /// <see cref="ApplyCrdtDeltaAsync(string, LatticeMergeMode, byte[])"/> that
    /// routes an absolute per-entry expiry (UTC
    /// <see cref="System.DateTime.Ticks"/>, already resolved on the handling
    /// silo) to the owning leaf. See
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.ApplyCrdtDeltaAsync(string, LatticeMergeMode, byte[], long)"/>
    /// for the max-absolute-ticks expiry-join contract. An
    /// <paramref name="expiresAtTicks"/> of <c>0</c> leaves any existing
    /// expiry unchanged.
    /// </summary>
    Task<HybridLogicalClock> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks);

    /// <summary>
    /// Inserts or updates multiple key-value pairs in a single traversal batch.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> so multiple producer
    /// flush slots aimed at the same per-shard activation can pipeline
    /// concurrent batches instead of serialising behind a single in-flight
    /// turn. Background: at <c>shardCount=16</c> and producer
    /// <c>flushConcurrency&gt;8</c>, every flush slot independently routes
    /// to the same <see cref="Orleans.Lattice.BPlusTree.Grains.ShardRootGrain"/> activation; the
    /// non-reentrant queue then grows to <c>NonReentrancyQueueSize=FC</c>
    /// and the second-from-front call routinely exceeds Orleans' 30 s
    /// response timeout. The bound is per-shard serial-turn pressure, not
    /// upstream <see cref="Orleans.Lattice.BPlusTree.Grains.LatticeGrain"/> work or provider commit p50
    /// (see U9g).
    /// </para>
    /// <para>
    /// <b>Note what that citation can and cannot support.</b> The
    /// <c>NonReentrancyQueueSize=</c> clause comes from Orleans' near-timeout
    /// diagnostic, which is emitted only for a request already approaching the
    /// response deadline and reports only that request's own wait. It can show
    /// that a queue existed once a call was already failing; it cannot measure
    /// how often or how deeply calls queue, because a grain type that queues
    /// deeply without tripping the timeout contributes nothing to it. Read
    /// <see cref="Orleans.Lattice.LatticeMetrics.GrainCallOutstandingDepth"/>
    /// (enabled by
    /// <see cref="Orleans.Lattice.LatticeServiceCollectionExtensions.AddLatticeGrainCallObservation"/>)
    /// for the uncensored per-grain-type distribution.
    /// </para>
    /// <para>
    /// Safety relies on three invariants that hold across interleaved
    /// turns on the same activation:
    /// </para>
    /// <list type="bullet">
    ///   <item>The per-activation grain-reference and routing-table caches
    ///   in <see cref="Orleans.Lattice.BPlusTree.Grains.ShardRootGrain"/>'s traversal partial are
    ///   <see cref="System.Collections.Concurrent.ConcurrentDictionary{TKey,TValue}"/>
    ///   instances, so two turns can read/write them concurrently.</item>
    ///   <item>The leaf apply path is LWW-convergent: two interleaved
    ///   batches that touch the same key resolve via HLC at the owning
    ///   leaf and converge regardless of arrival order.</item>
    ///   <item>Every shard-root <c>state.WriteStateAsync()</c> call is
    ///   routed through a single per-activation
    ///   <see cref="System.Threading.SemaphoreSlim"/>
    ///   (<c>WriteShardStateAsync()</c> in the main partial). This
    ///   serialises the storage I/O - including the
    ///   <c>PromoteRootAsync</c> / <c>CompletePromotionAsync</c> root
    ///   rewrite and the hot <c>MarkLeafDirtyAsync</c> write - while
    ///   leaving the surrounding compute interleaved. Closes the etag
    ///   race that surfaced as <c>InconsistentStateException</c> /
    ///   "Etag mismatch during Update" warnings on real Azure Tables when
    ///   <c>[AlwaysInterleave]</c> first shipped (U9g result, U9h-A fix
    ///).</item>
    /// </list>
    /// <para>
    /// The split-bubble loop in <c>SetManyLocalOnlyAsync</c> calls
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusInternalGrain.AcceptSplitAsync"/> against
    /// parent internals (which remain non-reentrant), so the per-shard
    /// split ordering is still serialised at the parent grain even under
    /// interleaved shard-root turns.
    /// </para>
    /// <para>
    /// This method and <see cref="SetManyWherePredicateAsync"/> count admitted
    /// batches until completion so grain-requested deactivation waits for them
    /// to drain. New batches are refused with a retriable fault before leaf
    /// dispatch once deactivation is requested. Ordinary serial turns do not
    /// wait for these batches.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task SetManyAsync(List<KeyValuePair<string, byte[]>> entries);

    /// <summary>
    /// An atomic-write saga's prepared batch (issue #6900): writes
    /// <paramref name="entries"/> exactly as <see cref="SetManyAsync"/> does, under the
    /// same guards, interleaving and batch-drain accounting, and returns the original
    /// prepare stamp of every entry as its leaves bucketed it - the answer
    /// <see cref="GetOriginalPrepareStampsAsync"/> would give for these keys - so the
    /// saga need not read the stamps back in a separate round.
    /// </summary>
    /// <param name="entries">The saga's prepared entries routed to this shard.</param>
    /// <returns>
    /// Each entry mapped to its stamp, or to <see langword="null"/> for a prepare that
    /// is not a marked last-writer-wins prepare; <see langword="null"/> as a whole
    /// when a leaf did not report every key it was sent, a leaf call was retried, or a
    /// leaf's silo predates the report.
    /// </returns>
    [AlwaysInterleave]
    Task<Dictionary<string, HybridLogicalClock?>?> SetManyPreparedAsync(List<KeyValuePair<string, byte[]>> entries);

    /// <summary>
    /// Conditional bulk write: routes <paramref name="entries"/> to their
    /// owning leaves, where each entry is committed only if its <b>current</b>
    /// stored value satisfies <paramref name="predicate"/> (the guard). Returns
    /// the set of keys actually written across this shard's leaves so the
    /// caller can distinguish guarded-out keys. The guard is evaluated once,
    /// server-side, at write time; committed entries become ordinary Set
    /// writes that replicate without re-evaluating the predicate.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the same reason as
    /// <see cref="SetManyAsync"/> and uses the same deactivation admission fence
    /// and batch-drain accounting, without blocking ordinary serial turns.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<IReadOnlyList<string>> SetManyWherePredicateAsync(List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate);

    /// <summary>
    /// Marks <paramref name="key"/> as deleted (tombstone).
    /// Returns <c>true</c> if the key was present and live.
    /// </summary>
    Task<bool> DeleteAsync(string key);

    /// <summary>
    /// Tombstones all live keys in the range [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>)
    /// by walking the leaf chain. Returns the total number of keys tombstoned.
    /// When <paramref name="predicate"/> is non-<see langword="null"/> only the
    /// in-range live keys whose value satisfies the predicate are tombstoned,
    /// and the matched key set is propagated to observers / the WAL so replay
    /// and replication reproduce it without re-evaluating the predicate.
    /// </summary>
    Task<int> DeleteRangeAsync(string startInclusive, string endExclusive, LatticePredicateNode? predicate = null);

    /// <summary>
    /// Work-bounded form of <see cref="DeleteRangeAsync"/>: tombstones matching
    /// keys across at most <see cref="LatticeOptions.MaxLeavesPerScanPage"/>
    /// leaves and then returns, releasing this non-reentrant shard so other
    /// traffic can interleave.
    /// <para>
    /// The caller drives the walk to completion by re-invoking with the
    /// returned <see cref="ShardRangeDeletePage.ResumeFromInclusive"/> as the
    /// next <paramref name="startInclusive"/>, until it comes back
    /// <see langword="null"/>. Resumption is by key rather than by leaf grain
    /// id, because Orleans grains are virtual and a leaf reclaimed between two
    /// batches would silently activate empty and end the walk early (issue 1955).
    /// </para>
    /// <para>
    /// This weakens no documented guarantee. <c>ILattice.DeleteRangeAsync</c>
    /// already fans out to every physical shard in parallel with no cross-shard
    /// atomicity, and its documented visibility is per-key only - "a concurrent
    /// saga may be observed as committed for some keys and pending for others".
    /// The whole-shard atomicity of the unbounded walk was an implementation
    /// artifact, not a contract (issue 1956). The end-state guarantee, that
    /// every key in the range is tombstoned, is preserved by the caller's loop.
    /// </para>
    /// <para>
    /// Each batch publishes its own <c>DeleteRange</c> observer notification
    /// carrying that batch's matched-key closure; the union across batches is
    /// the same closure the single unbounded notification carried, so
    /// replication apply still reproduces the tombstone set without
    /// re-evaluating the predicate.
    /// </para>
    /// </summary>
    Task<ShardRangeDeletePage> DeleteRangeBoundedAsync(string startInclusive, string endExclusive, LatticePredicateNode? predicate = null);

    /// <summary>
    /// The fenced counterpart of <see cref="DeleteRangeBoundedAsync"/> (epic #5605,
    /// member 2): one page of a range delete whose intent is open at the tree's
    /// range-delete fence. Every leaf record the walk appends is stamped with the
    /// tree's range-delete generation the <paramref name="ticket"/> carries, trusted as
    /// given. A record rejected because a close re-claimed the generation is re-stamped
    /// only while the walk's own intent is still open (rule 3), and otherwise appended
    /// unstamped. The existing method stays unfenced and appends unstamped (B2).
    /// </summary>
    /// <remarks>Called only while the caller's append-fence gate is open.</remarks>
    Task<ShardRangeDeletePage> DeleteRangeBoundedStampedAsync(
        string startInclusive,
        string endExclusive,
        LatticePredicateNode? predicate,
        Grains.RangeDeleteFenceTicket ticket);

    /// <summary>
    /// Reads this shard root's hand-off marker fresh from storage (epic #5605, member
    /// 2): whether its state is initialised, the open shard-level hand-offs with their
    /// ranges, the recent closes with their fence heads, and the routing generation. A
    /// leaf reads it before any live advance, after the last own append it would
    /// advance over.
    /// </summary>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/> and <see cref="ReadOnlyAttribute"/>: it
    /// is a new leaf-to-shard-root wait-for edge, and a serial shard-root turn that
    /// calls the leaf must not deadlock against it.
    /// </remarks>
    [AlwaysInterleave]
    [ReadOnly]
    Task<State.ShardHandOffState> GetHandOffMarkerAsync();

    /// <summary>
    /// A leaf's live-advance read (epic #5605, member 4): this shard's hand-off marker,
    /// read fresh, and whether <paramref name="leafId"/> is suspected to be an orphan:
    /// descent for <paramref name="lowKeyInclusive"/> does not reach it, or orphan repair
    /// is in progress. The leaf holds its live advance on any doubt.
    /// </summary>
    /// <param name="leafId">The asking leaf.</param>
    /// <param name="lowKeyInclusive">The leaf's declared low bound; <see langword="null"/> for the leftmost leaf.</param>
    /// <param name="highKeyExclusive">The leaf's declared high bound; <see langword="null"/> for the rightmost leaf.</param>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/> and <see cref="ReadOnlyAttribute"/>, as
    /// <see cref="GetHandOffMarkerAsync"/>: a serial shard-root turn that calls the leaf
    /// must not deadlock against the leaf's read. Called only while the caller's
    /// append-fence gate is open.
    /// </remarks>
    [AlwaysInterleave]
    [ReadOnly]
    Task<LeafLiveAdvanceView> GetLiveAdvanceViewAsync(GrainId leafId, string? lowKeyInclusive, string? highKeyExclusive);

    /// <summary>
    /// Whether descent for <paramref name="lowKeyInclusive"/> reaches
    /// <paramref name="leafId"/> over a settled routing structure (epic #5605, #5709,
    /// #5876): <see langword="false"/> both when it does not and when the structure was in
    /// motion, so a caller that acts only on <see langword="true"/> - a span-routing
    /// refresh - never trusts an undecided descent. A caller that must tell the two apart
    /// asks <see cref="GetDescentVerdictAsync"/>.
    /// </summary>
    /// <param name="leafId">The asking leaf.</param>
    /// <param name="lowKeyInclusive">The leaf's declared low bound; <see langword="null"/> for the leftmost leaf.</param>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/> and <see cref="ReadOnlyAttribute"/>, as
    /// <see cref="GetLiveAdvanceViewAsync"/>: the leaf asks from inside a write the shard
    /// root may itself be awaiting. Called only while the caller's append-fence gate is open.
    /// </remarks>
    [AlwaysInterleave]
    [ReadOnly]
    Task<bool> IsReachableByDescentAsync(GrainId leafId, string? lowKeyInclusive);

    /// <summary>
    /// The three-valued answer to whether descent for <paramref name="lowKeyInclusive"/>
    /// reaches <paramref name="leafId"/> (#5876, a5e2e2ef's D1): undecided when a mutation
    /// of the shard's routing structure was in flight before or after the descent, or
    /// completed during it. A leaf's reachability proof acts on it: undecided is no
    /// verdict, and the leaf appends unstamped for a backoff before it asks again.
    /// </summary>
    /// <param name="leafId">The asking leaf.</param>
    /// <param name="lowKeyInclusive">The leaf's declared low bound; <see langword="null"/> for the leftmost leaf.</param>
    /// <returns>The verdict.</returns>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/> and <see cref="ReadOnlyAttribute"/>, as
    /// <see cref="IsReachableByDescentAsync"/>.
    /// </remarks>
    [AlwaysInterleave]
    [ReadOnly]
    Task<DescentVerdict> GetDescentVerdictAsync(GrainId leafId, string? lowKeyInclusive);

    /// <summary>
    /// Opens a shard-level hand-off marker <paramref name="token"/> over
    /// <c>[low, high)</c>, idempotently (epic #5605, member 2). Called by the tree's
    /// range-delete fence for every shard of the tree.
    /// </summary>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/>: the range-delete fence calls it while
    /// a walk of this shard root may itself be waiting on that fence. Marker updates
    /// are serialised by the shard root itself.
    /// </remarks>
    [AlwaysInterleave]
    Task OpenHandOffMarkerAsync(string token, string? lowInclusive, string? highExclusive);

    /// <summary>
    /// Records the close of shard-level hand-off marker <paramref name="token"/> with the
    /// heads its fence returned, indexed by WAL partition (epic #5605, member 2).
    /// Idempotent.
    /// </summary>
    /// <remarks><see cref="AlwaysInterleaveAttribute"/>, as for <see cref="OpenHandOffMarkerAsync"/>.</remarks>
    [AlwaysInterleave]
    Task CloseHandOffMarkerAsync(string token, long[] heads);

    /// <summary>
    /// Ends the tree's range-delete window on this shard root (#6941): in one marker write,
    /// removes the window's <paramref name="token"/> and takes over the closes the fence's row
    /// held for it, each over its own range. Idempotent.
    /// </summary>
    /// <param name="token">The window's marker token.</param>
    /// <param name="closes">The closes of the deletes under the window, oldest first.</param>
    /// <param name="compactedHeads">The per-partition maximum of the closes the window no longer retains.</param>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/>, as for <see cref="OpenHandOffMarkerAsync"/>. A
    /// shard root on an older build answers with the definite "method unknown" failure, and
    /// the fence closes the token with <see cref="CloseHandOffMarkerAsync"/> instead.
    /// </remarks>
    [AlwaysInterleave]
    Task CloseRangeDeleteWindowAsync(string token, List<State.HandOffClose> closes, long[] compactedHeads);

    /// <summary>
    /// Work-bounded probe for a range delete's issue stamp (issue #4530): walks
    /// the same leaves <see cref="DeleteRangeBoundedAsync"/> would for
    /// [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) and
    /// returns the highest leaf clock among them, across at most
    /// <see cref="LatticeOptions.MaxLeavesPerScanPage"/> leaves per call. The
    /// caller drives it to completion with
    /// <see cref="ShardRangeClockPage.ResumeFromInclusive"/>, as for the delete.
    /// Writes nothing.
    /// </summary>
    Task<ShardRangeClockPage> GetRangeClockBoundedAsync(string startInclusive, string endExclusive);

    /// <summary>
    /// Returns the total number of live (non-tombstoned) keys in this shard's B+ tree
    /// by walking the leaf chain and summing per-leaf counts.
    /// </summary>
    Task<int> CountAsync();

    /// <summary>
    /// Returns the number of live (non-tombstoned) keys in this shard's B+ tree
    /// whose key falls in the half-open range [<paramref name="startInclusive"/>,
    /// <paramref name="endExclusive"/>) by walking the leaf chain and pushing the
    /// bound to each leaf. A <see langword="null"/> bound is unbounded on that
    /// side; <c>CountAsync(null, null)</c> is equivalent to <see cref="CountAsync()"/>.
    /// Counting stays server-side: only an integer crosses the wire, never keys.
    /// </summary>
    Task<int> CountAsync(string? startInclusive, string? endExclusive);

    /// <summary>
    /// Work-bounded form of <see cref="CountAsync(string?, string?)"/>: counts
    /// matching entries across a bounded number of leaves, then returns so the
    /// non-reentrant shard is released and other traffic can interleave.
    /// <para>
    /// Drive it by re-calling with the previous batch's
    /// <see cref="ShardCountPage.ResumeFromInclusive"/> as
    /// <paramref name="startInclusive"/> until it comes back
    /// <see langword="null"/>, then sum the batches. A batch is a partial count
    /// and is never a valid answer on its own.
    /// </para>
    /// <para>
    /// This weakens no documented guarantee. <c>ILattice.CountAsync</c> remains
    /// a single logical call, and its atomic visibility comes from the
    /// saga-decision snapshot pinned for the lifetime of the enumeration rather
    /// than from the granularity of any one shard call, so a batch boundary
    /// observes the identical view an uninterrupted walk would (issue 1971).
    /// </para>
    /// </summary>
    Task<ShardCountPage> CountBoundedAsync(string? startInclusive, string? endExclusive);

    /// <summary>
    /// Returns <see langword="true"/> as soon as this shard is found to hold at
    /// least one live (non-tombstoned) key, short-circuiting at the first
    /// non-empty leaf rather than walking the whole chain and summing as
    /// <see cref="CountAsync()"/> does. A non-empty shard therefore costs one
    /// leaf call in the common case, and an empty shard costs a walk of the
    /// (correspondingly short) chain.
    /// <para>
    /// Liveness is decided by the same per-leaf count this shard's
    /// <see cref="CountAsync()"/> uses, so TTL expiry, tombstones, pending saga
    /// outcomes, and the in-progress split boundary are all honoured
    /// identically by construction.
    /// </para>
    /// <para>
    /// Deliberately does <em>not</em> filter slots that an adaptive split has
    /// moved away. That filtering exists to stop a <em>count</em> from
    /// double-counting a migrating key that is briefly present on both the
    /// source and the destination shard; for an existence question a key seen
    /// twice is still just "a key exists", and the tree does hold it either
    /// way. Skipping the filter keeps the answer one-sided in the safe
    /// direction: this may report a shard non-empty while its last keys are
    /// migrating away, but it can never report empty while a key exists
    /// anywhere.
    /// </para>
    /// </summary>
    Task<bool> AnyAsync();

    /// <summary>
    /// Work-bounded form of <see cref="AnyAsync"/>: probes a bounded number of
    /// leaves, then returns so the non-reentrant shard is released.
    /// <para>
    /// A <see cref="ShardAnyPage.Found"/> of <see langword="true"/> ends the
    /// walk. Otherwise re-call with the previous batch's
    /// <see cref="ShardAnyPage.ResumeFromInclusive"/> until it comes back
    /// <see langword="null"/>, which is the only state that means the shard is
    /// genuinely empty. The bound only ever engages on an empty or
    /// fully-tombstoned shard, since a populated one short-circuits at its
    /// first non-empty leaf (issue 1971).
    /// </para>
    /// </summary>
    Task<ShardAnyPage> AnyBoundedAsync(string? resumeFromInclusive);

    /// <summary>
    /// Returns a page of live keys in this shard's B+ tree in sorted order,
    /// filtered to the [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) range.
    /// Pass <paramref name="continuationToken"/> (the last key from the previous page)
    /// to resume pagination; keys &gt; the token are returned.
    /// <para>
    /// Pass <paramref name="resumeFromKey"/> (the previous page's
    /// <see cref="KeysPage.ResumeFromKey"/>) whenever the previous page carried
    /// one: it is a leaf boundary, so a page the work bound stopped can be
    /// resumed even when it came back empty. Prefer it over the continuation
    /// token when both are available - it is strictly further along, so it also
    /// skips the sterile leaves the bounded call already walked (issue 1992).
    /// </para>
    /// </summary>
    Task<KeysPage> GetSortedKeysBatchAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken = null,
        Orleans.Lattice.LatticePredicateNode? predicate = null,
        string? resumeFromKey = null);

    /// <summary>
    /// Returns a page of live keys in <em>reverse</em> sorted order,
    /// filtered to the [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) range.
    /// Pass <paramref name="continuationToken"/> (the last key from the previous page)
    /// to resume pagination; keys &lt; the token are returned.
    /// <para>
    /// Pass <paramref name="resumeFromKey"/> (the previous page's
    /// <see cref="KeysPage.ResumeFromKey"/>) whenever the previous page carried
    /// one. On a reverse walk it is the last visited leaf's inclusive low bound,
    /// so keys &lt; it are returned (issue 1992).
    /// </para>
    /// </summary>
    Task<KeysPage> GetSortedKeysBatchReverseAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken = null,
        Orleans.Lattice.LatticePredicateNode? predicate = null,
        string? resumeFromKey = null);

    /// <summary>
    /// Returns a page of live key-value entries in this shard's B+ tree in sorted order,
    /// filtered to the [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) range.
    /// Pass <paramref name="continuationToken"/> (the last key from the previous page)
    /// to resume pagination; entries with keys &gt; the token are returned.
    /// <para>
    /// Pass <paramref name="resumeFromKey"/> (the previous page's
    /// <see cref="EntriesPage.ResumeFromKey"/>) whenever the previous page
    /// carried one; see <see cref="GetSortedKeysBatchAsync"/> (issue 1992).
    /// </para>
    /// </summary>
    Task<EntriesPage> GetSortedEntriesBatchAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken = null,
        Orleans.Lattice.LatticePredicateNode? predicate = null,
        string? resumeFromKey = null);

    /// <summary>
    /// Returns a page of live key-value entries in <em>reverse</em> sorted order,
    /// filtered to the [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) range.
    /// Pass <paramref name="continuationToken"/> (the last key from the previous page)
    /// to resume pagination; entries with keys &lt; the token are returned.
    /// <para>
    /// Pass <paramref name="resumeFromKey"/> (the previous page's
    /// <see cref="EntriesPage.ResumeFromKey"/>) whenever the previous page
    /// carried one; see <see cref="GetSortedKeysBatchReverseAsync"/> (issue 1992).
    /// </para>
    /// </summary>
    Task<EntriesPage> GetSortedEntriesBatchReverseAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken = null,
        Orleans.Lattice.LatticePredicateNode? predicate = null,
        string? resumeFromKey = null);

    /// <summary>
    /// Returns the <see cref="GrainId"/> of the leftmost leaf in this shard's B+ tree,
    /// or <c>null</c> if the tree has not been initialised yet.
    /// Used by the tombstone compaction grain to walk the leaf chain.
    /// </summary>
    Task<GrainId?> GetLeftmostLeafIdAsync();

    /// <summary>
    /// Folds up to <paramref name="maxLeaves"/> empty leaves out of this
    /// shard's leaf chain and returns how many were reclaimed.
    /// <para>
    /// Splits give a key range a way to grow its leaf count; without this
    /// there is no way back down. A range that once grew to many leaves and
    /// was then emptied keeps every leaf it ever reached, so activation
    /// scheduling, stored state and range-scan chain hops are all paid in
    /// proportion to the range's high-water mark rather than to the rows that
    /// are live now, and that cost never subsides on its own.
    /// </para>
    /// <para>
    /// The pass is conservative and moves no data: it folds out only leaves
    /// that hold no live rows and carry no split, seal or prepared
    /// transaction that could resurrect any. Every step is idempotent, so a
    /// pass interrupted part-way is finished by the next one. Returns zero,
    /// rather than throwing, when the shard has nothing to reclaim, has not
    /// been initialised, is a single-leaf tree, or is mid-way through a
    /// shard-level split.
    /// </para>
    /// <para>
    /// <paramref name="maxLeaves"/> bounds the walk as well as the fold. It
    /// has to: probing a leaf activates it and counts its rows, and this
    /// method holds the shard root's activation turn while it runs, so a pass
    /// that kept walking a long chain after spending its fold budget would
    /// head-of-line block every read and write on the shard behind thousands
    /// of sequential grain calls, and would activate every leaf in the shard
    /// to do it. A pass therefore stops early, and the next one resumes where
    /// it left off rather than re-walking the same prefix, so a chain longer
    /// than one pass's budget is still reclaimed over several passes.
    /// </para>
    /// </summary>
    Task<int> ReclaimEmptyLeavesAsync(int maxLeaves);

    /// <summary>
    /// Examines one work-bounded batch of this shard's leaf chain for leaves
    /// that are spliced into it but unreachable by descent from the shard
    /// root, and - unless <paramref name="dryRun"/> is set - unsplices the ones
    /// it can prove safe to remove.
    /// <para>
    /// An orphaned leaf is not cosmetic. Nothing routes writes to it, so it
    /// never checkpoints, so the WAL materialiser pin it published at birth can
    /// never advance - yet that pin is still counted in the trim floor. The WAL
    /// therefore never trims, and because compaction is strictly downstream of
    /// trim it never compacts either: one orphan removes every bound on a
    /// tree's WAL growth, permanently, and no amount of ordinary maintenance
    /// recovers it (issue 3269). The empty-leaf reclaim pass cannot help,
    /// because <c>IsReclaimCandidate</c> rejects on its first line for any leaf
    /// holding rows and an orphan characteristically holds a shadow copy of a
    /// live leaf's range.
    /// </para>
    /// <para>
    /// <b>It fails closed.</b> Before unsplicing anything it proves, key by
    /// key, that every row the orphan holds is readable from the
    /// descent-reachable leaf that owns it. A leaf that fails any check is
    /// left exactly as it was found and reported as a refusal. Nothing is
    /// assumed about duplication: the one orphan pair ever measured did hold
    /// duplicated keys, but that is a sample of one and the mechanism that
    /// mints an orphan guarantees nothing of the kind.
    /// </para>
    /// <para>
    /// The walk is bounded and resumable for the same reason every other
    /// chain walk on this grain is: probing a leaf activates it, and this
    /// method holds the shard root's non-reentrant activation turn while it
    /// runs. Drive batches until
    /// <see cref="OrphanedLeafRepairPage.ResumeFromInclusive"/> is
    /// <see langword="null"/>.
    /// </para>
    /// <para>
    /// Returns an empty page, rather than throwing, when the shard has not
    /// been initialised, is a single-leaf tree, or is mid-way through a
    /// shard-level split.
    /// </para>
    /// </summary>
    /// <param name="resumeFromInclusive">
    /// The previous page's resume key, or <see langword="null"/> to start at
    /// the head of the chain.
    /// </param>
    /// <param name="dryRun">
    /// When <see langword="true"/>, detects and verifies but mutates nothing,
    /// reporting <see cref="OrphanedLeafDisposition.Repairable"/> where a
    /// repair would report <see cref="OrphanedLeafDisposition.Repaired"/>. The
    /// detection and verification code is shared with the repair path rather
    /// than duplicated, so an inspection cannot disagree with the repair it
    /// predicts.
    /// </param>
    /// <param name="cancellationToken">Cancels the walk before the next leaf.</param>
    Task<OrphanedLeafRepairPage> RepairOrphanedLeavesAsync(
        string? resumeFromInclusive,
        bool dryRun,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Read-only orphan audit that counts every key outcome, bounded by the same
    /// walk and per-leaf key limits as repair. Never retires or unlinks a leaf.
    /// </summary>
    Task<OrphanedLeafRepairPage> SurveyOrphanedLeavesAsync(
        string? resumeFromInclusive,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the <see cref="GrainId"/> of the leaf a chain walk should start
    /// at, honouring an optional resume key, or <c>null</c> if the shard's tree
    /// has not been initialised yet.
    /// <para>
    /// This is the resume seam for the background coordinators' bounded leaf
    /// walks (issue 1973). A resume position is always a <b>key</b>, never a
    /// leaf grain id: Orleans grains are virtual, so a leaf reclaimed between
    /// two passes would activate empty with null siblings and the resumed walk
    /// would conclude it had reached the end of the chain, silently leaving the
    /// rest of the shard unvisited. Re-descending by key lands on whichever
    /// leaf now owns it, at the cost of one traversal.
    /// </para>
    /// <para>
    /// Like <see cref="GetLeftmostLeafIdAsync"/> this deliberately bypasses the
    /// shard's read gate, so a coordinator can keep draining a shard it has
    /// already frozen for its own callers.
    /// </para>
    /// </summary>
    /// <param name="resumeFromInclusive">
    /// The key to resume at, inclusive, or <c>null</c> to start at the leftmost
    /// leaf.
    /// </param>
    Task<GrainId?> GetLeafIdForKeyAsync(string? resumeFromInclusive);

    /// <summary>
    /// Bulk-loads pre-sorted key-value pairs into this shard, building leaves and
    /// internal nodes bottom-up. The shard must be empty: no root node, or only
    /// the seeded root leaf with no entry, live or tombstoned.
    /// Entries must already be sorted in ascending key order.
    /// </summary>
    /// <param name="operationId">Unique ID for idempotency. Retries with the same ID are no-ops.</param>
    /// <param name="sortedEntries">The entries to load, already sorted in ascending key order.</param>
    Task BulkLoadAsync(string operationId, List<KeyValuePair<string, byte[]>> sortedEntries);

    /// <summary>
    /// Bulk-loads pre-stamped <see cref="Orleans.Lattice.Primitives.LwwValue{T}"/> entries into an empty
    /// shard, preserving the original <see cref="Orleans.Lattice.HybridLogicalClock"/>
    /// version and <c>ExpiresAtTicks</c> on every entry. Used by
    /// snapshot / restore so TTL and source HLC metadata survive
    /// the transfer end-to-end. Entries must already be sorted in ascending
    /// key order.
    /// </summary>
    /// <param name="operationId">Unique ID for idempotency. Retries with the same ID are no-ops.</param>
    /// <param name="sortedEntries">The pre-stamped entries to load, already sorted in ascending key order.</param>
    Task BulkLoadRawAsync(string operationId, List<LwwEntry> sortedEntries);

    /// <summary>
    /// Whether the bulk load <paramref name="operationId"/> is running on this shard,
    /// has completed, or neither (#5812). A caller whose
    /// <see cref="BulkLoadRawAsync"/> or <see cref="BulkLoadAsync"/> outran the response
    /// timeout reads this instead of re-issuing a call that would queue behind the
    /// first: the shard root is not reentrant, so the re-issued call cannot start
    /// before the first ends. Interleaves with the running load and reads only
    /// activation memory and the persisted completion id, so it costs no storage read.
    /// A load reads as running until its whole call has ended, its switch's tail
    /// included, even though it records itself complete when it publishes its root.
    /// </summary>
    /// <param name="operationId">The bulk load's operation id.</param>
    /// <returns>The load's status on this shard.</returns>
    [AlwaysInterleave]
    [ReadOnly]
    Task<BulkOperationStatus> GetBulkOperationStatusAsync(string operationId);

    /// <summary>
    /// Appends a sorted batch of key-value pairs to the right edge of this shard's
    /// B+ tree. Creates new leaves as needed and propagates separators into
    /// internal nodes. Used by the streaming bulk-load extension method.
    /// <para>
    /// Re-delivery is a no-op whatever its operation id: when the shard holds every
    /// entry at or below its highest live key with the identical value, those entries
    /// are recognised as already grafted and skipped, so a resumed stream that re-sends a superseded
    /// batch, or a retry after a fault part-way through an append, grafts nothing
    /// twice (issue #5460).
    /// </para>
    /// <para>
    /// Nothing is refused (issue #5610). Entries at or below the shard's highest
    /// key that are not a re-delivery are merged into the leaves that own their
    /// keys, and the rows the rightmost leaf holds in the appended range are moved
    /// into the appended leaves. Every key resolves last-writer-wins on its stamp,
    /// so the later-stamped of a bulk entry and an existing row wins, as it does on
    /// every replica.
    /// </para>
    /// </summary>
    /// <param name="operationId">Unique ID for idempotency. Retries with the same ID are no-ops.</param>
    /// <param name="sortedEntries">The entries to append, sorted in ascending key order.</param>
    Task BulkAppendAsync(string operationId, List<KeyValuePair<string, byte[]>> sortedEntries);

    /// <summary>
    /// Marks this shard as deleted. Subsequent reads and writes will throw
    /// <see cref="InvalidOperationException"/>. Idempotent. Returns once the batch writes let in before
    /// have ended, or fails with a <see cref="TimeoutException"/> after a few seconds; the mark stays.
    /// </summary>
    Task MarkDeletedAsync();

    /// <summary>
    /// Clears the deleted flag on this shard, restoring it to normal operation.
    /// Idempotent.
    /// </summary>
    Task UnmarkDeletedAsync();

    /// <summary>
    /// Returns <c>true</c> if this shard has been marked as deleted.
    /// </summary>
    Task<bool> IsDeletedAsync();

    /// <summary>
    /// Pre-activates this shard's current root-node grain (root leaf when
    /// the tree is flat, root internal node otherwise) so the first
    /// traversing write does not pay placement-directory + grain-storage
    /// first-touch cost on the hot path. Idempotent.
    /// <para>
    /// On a brand-new shard with no root yet, warm-up runs the same
    /// <c>EnsureRootAsync</c> path the first traffic write would run -
    /// it creates the deterministic root leaf and persists the shard
    /// root's mapping. This is equivalent to the very first hot-path
    /// write performing root materialization, just moved to startup
    /// time, and it produces no extra grains the first write would not
    /// have produced anyway.
    /// </para>
    /// <para>
    /// Intended for benchmark / production startup proactive warm-up
    /// driven by <see cref="ILattice.WarmUpAsync"/>. Callers must treat
    /// transient <see cref="OrleansMessageRejectionException"/> the same
    /// way they treat it on <c>ReshardAsync</c> - the placement-
    /// directory cache can race a freshly-started silo - and apply
    /// bounded retry.
    /// </para>
    /// </summary>
    Task WarmUpAsync();

    /// <summary>
    /// Permanently purges all grains in this shard (leaves, internal nodes)
    /// by clearing their persistent state and deactivating them, then clears
    /// the shard root's own state. Called by <see cref="ITreeDeletionGrain"/>
    /// after the soft-delete window has elapsed.
    /// </summary>
    Task PurgeAsync();

    /// <summary>
    /// Releases the storage of a shard that an online shard consolidation has
    /// retired from the routing map, leaving only a routing tombstone behind.
    /// <para>
    /// Called by the consolidation coordinator once its fold has committed: the
    /// survivor has durably absorbed every entry (each merge is appended to the
    /// survivor's write-ahead log before it returns), the routing map no longer
    /// references this shard, and every slot it owned is recorded in its
    /// moved-away set. Without this, a retired donor kept every leaf and
    /// internal node it ever had, and each of those leaves kept its WAL
    /// materialiser pin at a frontier that could never advance again - a
    /// permanent floor under the tree's WAL trim horizon.
    /// </para>
    /// <para>
    /// Clears every leaf (which retires its WAL materialiser pins), every
    /// internal node and every leaf still owed a clear, then resets the shard
    /// root to an empty tombstone that keeps its moved-away slot fence. A
    /// retired shard never creates a new root: a routed operation is refused with
    /// <see cref="StaleShardRoutingException"/> so the caller refreshes its map,
    /// and a range-read page returns empty so the caller's map-version
    /// reconciliation reads the folded slots from their current owner.
    /// </para>
    /// <para>
    /// Fails closed. Refuses with <see cref="InvalidOperationException"/> - and
    /// changes nothing - when the shard still carries a migration record, a
    /// resize shadow-forward or redirect, or no moved-away fence, because any of
    /// those means the shard may still be the authoritative owner of live data.
    /// Idempotent and resumable: the retired flag is persisted before the storage
    /// walk, so a call interrupted part way is completed by re-issuing it.
    /// </para>
    /// <para>
    /// Returns once the retired flag is durable. The persisted flag alone fences
    /// the shard, so the storage walk itself runs on a later turn of this
    /// activation rather than holding the caller for the slowest leaf clear: a
    /// failed walk is retried with backoff, and a walk cut short by deactivation
    /// is resumed when the shard next activates. Where no timer runtime is
    /// available the walk runs inline before returning.
    /// </para>
    /// </summary>
    Task RetireAsync();

    /// <summary>
    /// Returns a shard retired by <see cref="RetireAsync"/> to service as an
    /// empty shard: finishes any interrupted release of its storage, clears its
    /// retired flag, and lifts its moved-away fence for exactly the slots in
    /// <paramref name="ownedSlots"/>. Fence entries for every other slot are
    /// kept, so a caller holding a map older than the one being published is
    /// still redirected rather than served. A no-op on a shard that is not
    /// retired.
    /// <para>
    /// Only valid when the routing map is being rebuilt over an observably empty
    /// tree - the online reshard's empty-tree path, which rebuilds the identity
    /// map over shard indices <c>0..n-1</c> and may therefore route to an index a
    /// shrink retired. Everywhere else a retired index is never reused: a slot
    /// reassignment raises the tree's split allocation high-water past it.
    /// </para>
    /// </summary>
    /// <param name="ownedSlots">The virtual slots the map being published routes to this shard.</param>
    /// <param name="virtualShardCount">The virtual slot count of that map.</param>
    Task ReviveAsync(int[] ownedSlots, int virtualShardCount);

    /// <summary>
    /// Fences this shard against the virtual slots a routing map being published
    /// takes away from it: records each slot in <paramref name="slots"/> as moved
    /// to the shard at the same position in <paramref name="newOwners"/>, persists
    /// that fence, and marks this shard's leaves so a write or read routed here by
    /// a caller still holding the previous map is refused with a stale-routing
    /// redirect instead of being served. Idempotent: re-fencing slots already
    /// fenced to the same owners writes nothing. A fence recorded under a
    /// different virtual slot count is replaced, because it cannot be read
    /// against this map.
    /// <para>
    /// Only valid when the routing map is being rebuilt over an observably empty
    /// tree - the online reshard's empty-tree path, which moves slots without a
    /// split or consolidation and so has no other seam that fences the previous
    /// owner (issue #4066). It must complete before the new map is published.
    /// </para>
    /// </summary>
    /// <param name="slots">The virtual slots the map being published moves off this shard.</param>
    /// <param name="newOwners">The physical shard index each slot moves to, positionally matched to <paramref name="slots"/>.</param>
    /// <param name="virtualShardCount">The virtual slot count of that map.</param>
    Task FenceMovedSlotsAsync(int[] slots, int[] newOwners, int virtualShardCount);

    /// <summary>
    /// Returns <c>true</c> once <see cref="RetireAsync"/> has retired this shard.
    /// </summary>
    Task<bool> IsRetiredAsync();

    /// <summary>
    /// Re-asserts the owning-tree binding on every node this shard still
    /// routes to, repairing a topology left half-torn-down by an interrupted
    /// <see cref="PurgeAsync"/>. Called by <see cref="ITreeDeletionGrain"/> on
    /// the recovery path.
    /// <para>
    /// <see cref="PurgeAsync"/> clears its child nodes before its own state, so
    /// a purge that dies part-way (a grain-call timeout, a storage fault, a
    /// silo restart) leaves this shard root pointing at nodes whose state -
    /// including the <c>TreeId</c> the shard root seeded at creation - has been
    /// wiped. Because the creation branch that seeds a node is guarded by the
    /// shard root's own <c>RootNodeId</c>, nothing ever re-seeds them, and a
    /// recovered tree routes writes to a leaf that rejects every typed CRDT
    /// apply with <see cref="LatticeCrdtShapeNotRegisteredException"/> forever.
    /// </para>
    /// <para>
    /// Each routed leaf is re-bound through <see cref="IBPlusLeafGrain.RecoverBindingAsync"/>,
    /// which re-creates a rowless leaf empty only when its own row record shows the
    /// purge cleared it, and refuses any other rowless leaf, whose row may have been
    /// lost (issue #4700). The walk reads every internal node; the leaf work is
    /// paged so one call stays bounded: the call handles the leaves from
    /// <paramref name="fromLeafIndex"/> on, and returns where the next call resumes,
    /// or <c>-1</c> once the shard is done. Idempotent, and safe to call on a shard
    /// that was never purged. A failure - a walk fault, or a fault reading a leaf's
    /// record - propagates, so the recovery is retried rather than leaving a cleared
    /// leaf with no path back.
    /// </para>
    /// </summary>
    /// <param name="fromLeafIndex">The index of the first routed leaf to re-bind; <c>0</c> to start.</param>
    /// <returns>The index to resume from, or <c>-1</c> when every leaf has been handled.</returns>
    Task<int> ReseedNodeBindingsAsync(int fromLeafIndex);

    /// <summary>
    /// Merges entries into this shard using LWW (Last-Writer-Wins) semantics,
    /// preserving original
    /// <see cref="Orleans.Lattice.Primitives.LwwValue{T}"/> timestamps. Routes
    /// each entry to the correct leaf via tree traversal and handles splits.
    /// Used by the tree merge operation.
    /// <para>
    /// When <paramref name="isCrossShardMigration"/> is <c>true</c>, the
    /// merge runs the asymmetric migration-vs-foreground rule on the leaf:
    /// see <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.MergeManyAsync"/> for the full
    /// contract. The flag is intended for the cross-shard migration
    /// callsites only (the source-shard drain in
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.TreeShardSplitGrain"/>
    /// and the per-write shadow-forward in <c>ShardRootGrain.Split.cs</c>).
    /// All other callers (cross-cluster replication, tree-merge, snapshot
    /// restore, online tree-resize shadow-forward) MUST pass <c>false</c>
    /// so the merge runs the symmetric LWW-by-HLC contract.
    /// </para>
    /// </summary>
    Task MergeManyAsync(Dictionary<string, Orleans.Lattice.Primitives.LwwValue<byte[]>> entries, bool isCrossShardMigration = false);

    /// <summary>
    /// Batched typed CRDT delta apply: buckets the batch by routed leaf,
    /// dispatches one batched RPC per leaf in parallel, and promotes any
    /// resulting splits sequentially. The CRDT counterpart of
    /// <see cref="SetManyAsync"/>.
    /// <para>
    /// <b>Not atomic.</b> A partial failure leaves the batch half-applied; the
    /// CRDT fold makes a caller retry converge rather than clobber.
    /// </para>
    /// </summary>
    /// <param name="deltas">The key / typed-delta-bytes pairs to apply.</param>
    /// <param name="mode">
    /// The CRDT merge mode for the whole batch. A tree resolves exactly one CRDT
    /// shape, so the mode is per batch rather than per entry.
    /// </param>
    Task ApplyCrdtDeltaManyAsync(List<KeyValuePair<string, byte[]>> deltas, LatticeMergeMode mode);

    /// <summary>
    /// Routes <paramref name="keys"/> to their owning leaves and
    /// invokes <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.MarkSagaShadowAsync"/> on
    /// each leaf with the subset of keys it owns. Used by the split
    /// coordinator to install destination-side shadow markers naming
    /// the in-flight source-side saga
    /// <paramref name="transactionId"/> whose prepared mutations
    /// touched migrating keys. See <c>MarkSagaShadowAsync</c> on
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain"/> for the full atomic-visibility
    /// rationale.
    /// <para>
    /// Idempotent on identical input. Empty key lists are a no-op;
    /// <paramref name="transactionId"/> must be non-empty.
    /// </para>
    /// </summary>
    /// <param name="transactionId">Source-side saga id whose prepared mutations affected the listed keys.</param>
    /// <param name="keys">Keys to shadow. Routed per-leaf internally.</param>
    Task MarkSagaShadowAsync(Guid transactionId, IReadOnlyList<string> keys);

    /// <summary>
    /// Returns this shard's hotness counters, split status, and pending-bulk
    /// status in one grain turn - the three values the hot-shard monitor and
    /// the shard-healing orchestrator sample per shard on every pass, so a
    /// sampler pays one call per shard. The hotness counters are volatile and
    /// in memory: they track reads and writes since grain activation and reset
    /// on deactivation, so split coordinators detect hot shards without
    /// persistence overhead. The split status equals what
    /// <see cref="IsSplittingAsync"/> returns, and the pending-bulk status is
    /// <see langword="true"/> while a bulk-load or bulk-append operation has not
    /// yet been fully grafted into the tree, which suppresses splits.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> because
    /// it is a pure synchronous read with no awaits and no mutation, so it cannot
    /// race any other in-flight turn. Bypassing the
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.SetManyAsync(System.Collections.Generic.List{System.Collections.Generic.KeyValuePair{string, byte[]}})"/>
    /// reentrancy queue is required so the monitor does not time out (and fire
    /// spurious reshards) when the shard is at sustained producer pressure
    /// (see U9d, and issue 2262). The three values are read in one synchronous
    /// step, so they are at least as consistent with each other as three
    /// interleaved calls were.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<ShardSamplingStatus> GetSamplingStatusAsync();

    /// <summary>
    /// Returns a complete <see cref="ShardDiagnosticReport"/> for this shard.
    /// Bundles depth, root-is-leaf, split/bulk state, live-key count, and
    /// hotness into a single RPC. When <paramref name="deep"/> is <c>true</c>,
    /// walks the shard's leaf chain to aggregate tombstone-and-expired counts.
    /// Only the shard index is left unset - the caller stamps it from the key.
    /// </summary>
    Task<ShardDiagnosticReport> GetDiagnosticsAsync(bool deep);

    /// <summary>
    /// Work-bounded batch of <see cref="GetDiagnosticsAsync"/>: aggregates key
    /// counts across a bounded number of leaves, then returns so the shard is
    /// released to other callers.
    /// <para>
    /// The unbounded walk held this non-reentrant shard for the length of its
    /// whole leaf chain, head-of-line-blocking every other request to the shard
    /// - point reads, writes, splits and health probes alike - for a report
    /// nobody was waiting on (issue 1972).
    /// </para>
    /// </summary>
    /// <param name="deep">Whether to read full per-leaf stats (including tombstones).</param>
    /// <param name="resumeFromInclusive">
    /// The resume position from the previous batch's
    /// <see cref="ShardDiagnosticsPage.ResumeFromInclusive"/>, or
    /// <see langword="null"/> to start at the leftmost leaf.
    /// </param>
    Task<ShardDiagnosticsPage> GetDiagnosticsBoundedAsync(bool deep, string? resumeFromInclusive);

    /// <summary>
    /// Returns this shard's byte-accurate storage-usage rollup - the summed
    /// serialized leaf-state byte footprint and the summed persisted-snapshot
    /// byte footprint across every leaf in the shard's chain - used by the
    /// byte-accurate storage-usage aggregator
    /// (<see cref="ILattice.GetStorageUsageAsync"/>). Served in O(1) from
    /// the shard root's incrementally-maintained
    /// <c>ShardRootState.LeafStateBytesTotal</c> and
    /// <c>SnapshotBytesTotal</c>: leaves push their per-leaf
    /// <see cref="State.LeafByteFootprint"/> via
    /// <see cref="PublishLeafByteFootprintAsync"/> on every commit boundary,
    /// and the shard root keeps the running totals current without ever
    /// walking the leaf chain on the read path. An empty shard returns a
    /// zeroed rollup. The deep walk that fans out across every leaf is now
    /// reserved for the operator-driven re-anchor seam
    /// (<see cref="RefreshLeafByteFootprintsAsync"/>) so a routine
    /// dashboard scrape never pins an idle leaf into memory.
    /// </summary>
    /// <param name="cancellationToken">Cancels the read before it touches state.</param>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/>: an O(1) read of activation-scoped
    /// totals that the storage-usage aggregator polls on every shard. Serial, it was
    /// a point-write quiesce barrier: each poll held back every new point write on
    /// the shard until the in-flight ones drained, so one slow write after a silo
    /// loss turned every poll into a write outage on that shard (issue #6751). The
    /// totals are only mutated by the already-interleaved
    /// <see cref="PublishLeafByteFootprintAsync"/>, so the read needs no exclusion.
    /// </remarks>
    [AlwaysInterleave]
    [ReadOnly]
    Task<ShardStorageUsage> GetStorageUsageAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Records the byte-accurate footprint <paramref name="footprint"/> for
    /// the leaf identified by <paramref name="leafKey"/>. Called by the leaf
    /// grain on every commit boundary so the shard root's running totals
    /// stay current without a periodic fan-out. Passing
    /// <see cref="State.LeafByteFootprint.Removed"/> drops the leaf's
    /// contribution (used after split-donation or merge-removal). Idempotent
    /// on identical re-publishes (the totals are unchanged when the new
    /// footprint matches the previously recorded one).
    /// </summary>
    /// <param name="leafKey">The leaf's Guid grain key.</param>
    /// <param name="footprint">The leaf's freshly-sampled footprint, or <see cref="State.LeafByteFootprint.Removed"/>.</param>
    [AlwaysInterleave]
    Task PublishLeafByteFootprintAsync(Guid leafKey, State.LeafByteFootprint footprint);

    /// <summary>
    /// Operator-driven deep re-anchor of the shard's incrementally-tracked
    /// leaf byte totals. Walks the leaf chain, queries each leaf's current
    /// state-bytes and snapshot-bytes, and overwrites
    /// <c>ShardRootState.LeafByteFootprints</c> plus the running totals to
    /// match. Reserved for <see cref="ILatticeAdmin.RefreshStorageUsageAsync"/>;
    /// the polling path never invokes it. Returns the freshly assembled
    /// shard rollup so the caller can return the deep figure directly.
    /// </summary>
    /// <param name="cancellationToken">Cancels the leaf-chain walk between leaves.</param>
    Task<ShardStorageUsage> RefreshLeafByteFootprintsAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Work-bounded batch of <see cref="RefreshLeafByteFootprintsAsync"/>: sums
    /// per-leaf byte footprints across a bounded number of leaves, then returns
    /// so the shard is released to other callers (issue 1972).
    /// <para>
    /// The activation-scoped totals are re-anchored only on the batch that
    /// completes the walk, and only from <paramref name="accumulatedSoFar"/>
    /// plus that batch's own leaves. Re-anchoring per batch would leave the
    /// shard advertising a fraction of its own footprint to every concurrent
    /// reader until the walk finished.
    /// </para>
    /// </summary>
    /// <param name="resumeFromInclusive">
    /// The resume position from the previous batch's
    /// <see cref="ShardStorageUsagePage.ResumeFromInclusive"/>, or
    /// <see langword="null"/> to start at the leftmost leaf.
    /// </param>
    /// <param name="accumulatedSoFar">
    /// The total the driver has accumulated from previous batches, used to
    /// re-anchor the running totals when this batch completes the walk. Ignored
    /// on a batch that does not complete it.
    /// </param>
    /// <param name="cancellationToken">Cancels the walk between leaves.</param>
    Task<ShardStorageUsagePage> RefreshLeafByteFootprintsBoundedAsync(
        string? resumeFromInclusive,
        ShardStorageUsage accumulatedSoFar,
        CancellationToken cancellationToken);

    /// <summary>
    /// Returns a deterministic XxHash128 <see cref="LeafProjectionDigest"/>
    /// for this entire shard - chains every leaf's digest through XxHash128
    /// in leaf-chain order so two silos with the same applied WAL prefix
    /// produce byte-identical digests. Used by chaos tests and operator
    /// tooling to detect cross-silo divergence.
    /// </summary>
    /// <param name="cancellationToken">Cancels the leaf-chain walk between leaves.</param>
    Task<LeafProjectionDigest> GetShardProjectionDigestAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Returns a deterministic XxHash128 <see cref="LeafProjectionDigest"/>
    /// for the half-open key range [<paramref name="startInclusive"/>,
    /// <paramref name="endExclusive"/>) of this shard's B+ tree - the
    /// range-scoped analogue of <see cref="GetShardProjectionDigestAsync"/>.
    /// A <see langword="null"/> bound denotes negative infinity
    /// (<paramref name="startInclusive"/>) or positive infinity
    /// (<paramref name="endExclusive"/>); passing both as
    /// <see langword="null"/> produces a digest byte-identical to
    /// <see cref="GetShardProjectionDigestAsync"/>. The fold descends the
    /// internal-node tree by separator-key range, touches only the leaves
    /// (and whole subtrees) that overlap the query range, and combines them
    /// with the same algebra the internal nodes use (XOR the raw
    /// projection hashes, sum the entry counts, max-reduce the checkpoint
    /// offsets) before wrapping the result in the same
    /// XxHash128(rawHash || entryCount || checkpointOffset) shape an
    /// internal node spanning exactly that range would publish. Because the
    /// per-entry contribution is content-only, two clusters holding the same
    /// logical entries in the range compute the same raw fold regardless of
    /// how each cluster physically split its leaves. This is the core
    /// primitive that backs the cross-cluster anti-entropy Merkle walk's
    /// separator-key-bounded localisation. Strictly read-only.
    /// </summary>
    /// <param name="startInclusive">Inclusive lower key bound, or <see langword="null"/> for unbounded below.</param>
    /// <param name="endExclusive">Exclusive upper key bound, or <see langword="null"/> for unbounded above.</param>
    /// <param name="cancellationToken">Cancels the range descent between nodes.</param>
    Task<LeafProjectionDigest> GetShardProjectionDigestForRangeAsync(
        string? startInclusive,
        string? endExclusive,
        CancellationToken cancellationToken);

    /// <summary>
    /// Returns a read-only reference to this shard's current root node - its
    /// grain identity and whether it is a leaf (flat tree) or an internal node
    /// - or <see langword="null"/> when the shard has no root yet (empty
    /// shard). The reference is the entry point for a read-only anti-entropy
    /// drift-localisation traversal that descends the internal-node tree by
    /// separator-key range; combined with
    /// <see cref="IBPlusInternalGrain.GetRoutingTableAsync"/> and
    /// <see cref="IBPlusInternalGrain.GetSubtreeProjectionDigestAsync"/> it lets
    /// a caller walk the tree top-down without mutating any state.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/>: the
    /// implementation is a synchronous read of the shard root's in-memory
    /// <c>RootNodeId</c> / <c>RootIsLeaf</c> slots wrapped in
    /// <see cref="Task.FromResult{TResult}(TResult)"/>, so it cannot race any
    /// other in-flight turn and never queues behind producer writes. The
    /// returned reference is a best-effort point-in-time snapshot; it never
    /// mutates data or any cursor.
    /// </para>
    /// </summary>
    [Orleans.Concurrency.AlwaysInterleave]
    Task<ShardRootNodeRef?> GetRootNodeRefAsync();

    /// <summary>
    /// Returns a read-only <see cref="ShardTopologyNode"/> tree describing
    /// this shard's structure - node key ranges, per-subtree live/tombstone
    /// counts, depth and fanout - reconstructed from the per-child digest
    /// snapshots that mutations already propagate up the internal-node chain.
    /// Internal nodes are expanded down to <paramref name="depthLimit"/>
    /// levels (0 = root summary only); leaves are summarised from their
    /// parent's stored snapshot, so the read never fans out to the leaf
    /// chain except in the flat-tree case, where the single root leaf is
    /// read once.
    /// </summary>
    Task<ShardTopologyNode> GetTopologySnapshotAsync(int depthLimit, CancellationToken cancellationToken);

    /// <summary>
    /// Operator-tooling rebuild: clears the materialised projection state
    /// (entries, projection hash, persisted checkpoint offset, pending-tx
    /// machinery) on every leaf in this shard's chain and forces each
    /// leaf to deactivate so its next activation re-materialises the
    /// projection through the existing activation-time path, reloading the
    /// leaf's snapshot where a usable one exists (the rebuild does not clear
    /// it) and replaying the write-ahead log after it. Topology-bearing slots (tree id,
    /// shard index, sibling pointers, key range bounds, parent pointer,
    /// split markers) are preserved verbatim so the rebuild observes
    /// the same WAL-filter ownership context the pre-rebuild leaves
    /// used. Used after a corrupt-projection incident, where it re-derives
    /// only the part no snapshot covers, or to bring back leaves refused
    /// with <see cref="LeafProjectionStaleException"/> once the loss of the
    /// trimmed range is accepted; an over-budget replay against
    /// <see cref="LatticeOptions.MaxLeafReplayEntries"/> is advisory and
    /// needs no rebuild.
    /// <para>
    /// Failures propagate. A transient storage failure on a single leaf
    /// aborts the fan-out with the unaffected leaves' rebuilds already
    /// applied; the operation is safe to retry because every leaf
    /// rebuild is independently idempotent.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancels the leaf-chain walk between leaves.</param>
    Task RebuildShardProjectionAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Work-bounded batch of <see cref="RebuildShardProjectionAsync"/>:
    /// rebuilds the projection of a bounded number of leaves, then returns so
    /// the shard is released to other callers (issue 1972).
    /// <para>
    /// This weakens no guarantee, because the rebuild never offered a
    /// tree-wide one: as documented above it applies leaf by leaf, each leaf's
    /// rebuild is independently idempotent, and cancelling already leaves the
    /// shard partially rebuilt. A batch boundary produces the same partial
    /// state deliberately rather than by cancellation.
    /// </para>
    /// </summary>
    /// <param name="resumeFromInclusive">
    /// The resume position from the previous batch's
    /// <see cref="ShardProjectionRebuildPage.ResumeFromInclusive"/>, or
    /// <see langword="null"/> to start at the leftmost leaf.
    /// </param>
    /// <param name="cancellationToken">Cancels the walk before the next leaf.</param>
    Task<ShardProjectionRebuildPage> RebuildShardProjectionBoundedAsync(
        string? resumeFromInclusive,
        CancellationToken cancellationToken);

    /// <summary>
    /// Returns the materialiser-lag value for this shard - the gap
    /// between the per-shard write-ahead log head offset and the
    /// minimum projection-checkpoint offset across every leaf in this
    /// shard's chain. A non-zero return value means the shard's
    /// projection has not yet caught up to the durable WAL head and is
    /// the back-pressure signal that complements the replication
    /// receiver's apply-lag gauge.
    /// </summary>
    /// <param name="cancellationToken">Cancels the leaf-chain walk between leaves.</param>
    Task<long> GetShardMaterialiserLagAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Work-bounded batch of <see cref="GetShardMaterialiserLagAsync"/>:
    /// reduces the projection checkpoint across a bounded number of leaves,
    /// then returns so the shard is released to other callers (issue 1972).
    /// <para>
    /// The per-partition WAL heads are captured once, on the batch called with
    /// a <see langword="null"/> resume position, and reported through
    /// <see cref="ShardMaterialiserLagPage.WalHeadOffsets"/>. Re-reading them on
    /// a later batch would measure a fresher head against checkpoints gathered
    /// earlier and inflate the reported lag by whatever the tree committed
    /// mid-walk.
    /// </para>
    /// </summary>
    /// <param name="resumeFromInclusive">
    /// The resume position from the previous batch's
    /// <see cref="ShardMaterialiserLagPage.ResumeFromInclusive"/>, or
    /// <see langword="null"/> to start at the leftmost leaf.
    /// </param>
    /// <param name="cancellationToken">Cancels the walk between leaves.</param>
    Task<ShardMaterialiserLagPage> GetShardMaterialiserLagBoundedAsync(
        string? resumeFromInclusive,
        CancellationToken cancellationToken);

    /// <summary>
    /// Captures the shard's current write-ahead-log head offset (the
    /// next-to-be-assigned sequence number) for a zero-observable-
    /// writes snapshot cursor opened by
    /// <see cref="ILattice.OpenSnapshotKeyCursorAsync"/> /
    /// <see cref="ILattice.OpenSnapshotEntryCursorAsync"/>. The
    /// returned offsets are the upper bound of the WAL prefix a
    /// per-shard snapshot leaf will replay to materialise this
    /// shard's view of the snapshot: replay covers offsets
    /// <c>[0, value)</c> per partition, so a write that appends after
    /// this call is invisible by construction.
    /// <para>
    /// Returns one offset per WAL partition (length equal to the
    /// shard's pinned <see cref="LatticeOptions.WalPartitions"/>).
    /// Under the default single-partition shape the array has a
    /// single element. The fan-out across shards is concurrent and
    /// not linearisable in real time; the snapshot's
    /// <see cref="LatticeSnapshotCoordinate.RegistrySnapshotHlc"/>
    /// resolves saga visibility uniformly across shards so any
    /// single atomic write is all-or-nothing on every shard it
    /// touched.
    /// </para>
    /// </summary>
    /// <param name="cancellationToken">Cancels the underlying coordinator RPC.</param>
    Task<long[]> SnapshotWalHeadAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Captures a frozen, fully-materialised projection baseline for this shard
    /// at snapshot-cursor open time, keyed by <paramref name="token"/> (the
    /// per-cursor
    /// <see cref="LatticeSnapshotCoordinate.SnapshotBaselineToken"/>). Walks the
    /// shard's leaf chain, freezes every leaf's committed cache plus
    /// per-partition frontier and prepared sagas, captures a uniform
    /// per-partition <c>capturedHead</c> after every freeze (so
    /// <c>frontier_p &lt;= capturedHead_p</c> with no overshoot), folds each
    /// leaf's own <c>(frontier_p, capturedHead_p]</c> WAL tail exactly once
    /// (CRDT folds are not idempotent), unions the per-leaf results, and
    /// <b>seeds them in memory</b> directly into the transient per-shard
    /// <see cref="ISnapshotLeafGrain"/> the cursor will read.
    /// <para>
    /// The freeze is correctness-forced for every shard, but the durable write
    /// is now lazy (issue #916): the baseline lives only in the snapshot leaf's
    /// memory until the owning cursor's first page returns <c>HasMore = true</c>,
    /// at which point the leaf flushes it to the per-cursor, per-shard
    /// <see cref="Grains.ISnapshotBaselineStorageGrain"/>. A snapshot that drains
    /// in a single page therefore performs no durable baseline write at capture
    /// and no durable delete at close.
    /// </para>
    /// <para>
    /// This is the fix for the class of bug where a zero-observable-writes
    /// snapshot scan replayed the WAL from offset 0 and silently returned
    /// empty / partial results once <c>LatticeWalGc</c> trimmed the prefix the
    /// replay needed. Serving the cursor from the frozen baseline removes the
    /// dependency on the WAL prefix entirely.
    /// </para>
    /// </summary>
    /// <param name="token">
    /// The cursor's per-open baseline token. Must not be <see cref="Guid.Empty"/>.
    /// </param>
    /// <param name="cancellationToken">Cancels the leaf-chain walk and the per-leaf folds.</param>
    /// <returns>
    /// The uniform per-partition WAL head the baseline was frozen at (carried
    /// onto the snapshot coordinate for the WAL retention pin and diagnostics)
    /// and the materialised row count used by the snapshot-open budget gate.
    /// </returns>
    Task<SnapshotBaselineCaptureResult> CaptureSnapshotBaselineAsync(Guid token, CancellationToken cancellationToken);

    /// <summary>
    /// <see cref="CaptureSnapshotBaselineAsync(Guid, CancellationToken)"/> for a
    /// snapshot capture that holds a saga decision gate (issue #4485): every
    /// leaf's fold resolves its still-pending prepared buckets against the
    /// gate's decision snapshot (see
    /// <see cref="IBPlusLeafGrain.FoldTailOntoFrozenGatedAsync"/>), so every
    /// shard of the capture puts each saga on the same side.
    /// </summary>
    /// <param name="token">The cursor's per-open baseline token. Must not be <see cref="Guid.Empty"/>.</param>
    /// <param name="decisionGate">The capture's decision gate.</param>
    /// <param name="cancellationToken">Cancels the leaf-chain walk and the per-leaf folds.</param>
    /// <returns>As <see cref="CaptureSnapshotBaselineAsync(Guid, CancellationToken)"/>.</returns>
    Task<SnapshotBaselineCaptureResult> CaptureGatedSnapshotBaselineAsync(
        Guid token,
        SnapshotDecisionGate decisionGate,
        CancellationToken cancellationToken);

    /// <summary>
    /// Marks this shard as the source of an in-progress adaptive split.
    /// While the returned task is incomplete or the split has not been completed,
    /// every write to a key whose virtual slot is in <paramref name="movedSlots"/>
    /// is mirrored to the shard at <paramref name="targetShardIndex"/> via
    /// <see cref="MergeManyAsync"/>, preserving HLC timestamps for CRDT-safe
    /// convergence. Reads continue to be served locally.
    /// <para>
    /// Idempotent: if the shard is already in <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.BeginShadowWrite"/>
    /// or <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.Drain"/> with a matching
    /// <paramref name="targetShardIndex"/> and <paramref name="movedSlots"/>, the call
    /// is a no-op.
    /// </para>
    /// <para>
    /// Throws <see cref="InvalidOperationException"/> when the shard already
    /// carries a different migration record, or when an online consolidation
    /// has retired it: both are refusals the caller unwinds, never faults to
    /// retry.
    /// </para>
    /// </summary>
    Task BeginSplitAsync(int targetShardIndex, int[] movedSlots, int virtualShardCount);

    /// <summary>
    /// Transitions this shard's in-progress split to the <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitPhase.Reject"/>
    /// phase. Subsequent reads and writes to keys in any of the moved virtual slots
    /// throw <see cref="StaleShardRoutingException"/>, which the calling
    /// <c>LatticeGrain</c> catches to refresh its cached <see cref="ShardMap"/> and
    /// retry against the new physical shard. Idempotent.
    /// </summary>
    Task EnterRejectPhaseAsync();

    /// <summary>
    /// Seals every moved-slot leaf, then persists Reject in the same shard turn.
    /// A failed seal leaves Reject unapplied; retries retain both operations'
    /// idempotence. The coordinator must still drain before publishing its map.
    /// </summary>
    Task SealMovedSlotsAndEnterRejectAsync(int[] sortedMovedSlots, int virtualShardCount);

    /// <summary>
    /// Clears the in-progress split state on this shard. Called by the split
    /// coordinator after the post-swap cleanup phase has finished tombstoning
    /// the moved entries. Idempotent.
    /// </summary>
    Task CompleteSplitAsync();

    /// <summary>
    /// Lifts this shard's permanent moved-away seal for
    /// <paramref name="sortedSlots"/> - both the shard-level
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/>
    /// record and the matching per-leaf seal - and returns the number of slots
    /// actually reclaimed.
    /// <para>
    /// Called by the online consolidation coordinator on the <b>survivor</b>
    /// shard immediately before the routing map is re-pointed onto it. A
    /// survivor is very often the shard the donor was originally split out of,
    /// so it still refuses the very slots it is about to own again; without
    /// this call the reclaimed keys would be permanently unreachable, the map
    /// routing readers to the survivor and the survivor routing them back to
    /// the retired donor.
    /// </para>
    /// <para>
    /// Idempotent: reclaiming a slot that is not sealed is a no-op and
    /// contributes nothing to the returned count, so a re-driven consolidation
    /// converges. The shard routing fence is kept until every leaf has durably
    /// lifted its seal, so a failed leaf call remains retryable after shard
    /// reactivation. Slots recorded under a different virtual shard count are
    /// left untouched. Throws
    /// <see cref="InvalidOperationException"/> when an adaptive split on this
    /// shard is actively migrating one of the requested slots away.
    /// </para>
    /// </summary>
    /// <param name="sortedSlots">Sorted, distinct virtual slots to reclaim.</param>
    /// <param name="virtualShardCount">Virtual shard count the slots are expressed in.</param>
    Task<int> ReclaimSlotsAsync(int[] sortedSlots, int virtualShardCount);

    /// <summary>
    /// Has this shard, the survivor of shard fold <paramref name="operationId"/>, take the fold's
    /// saga prepares into those of <paramref name="sortedSlots"/> it has sealed (issue #6987).
    /// Without it an atomic write to a folding key is refused until the fold ends. Called before
    /// the donor starts to forward, and again before each copy pass; a repeat writes nothing.
    /// Replaces the admission of any other fold. <see cref="ReclaimSlotsAsync"/> ends it.
    /// </summary>
    /// <param name="operationId">The fold's operation id, which each of its prepares names.</param>
    /// <param name="sortedSlots">The sorted, distinct virtual slots the fold brings.</param>
    /// <param name="virtualShardCount">Virtual shard count the slots are expressed in.</param>
    /// <returns><see langword="false"/> when none of the slots is sealed here, so nothing needs admitting.</returns>
    Task<bool> AdmitFoldAsync(string operationId, int[] sortedSlots, int virtualShardCount);

    /// <summary>
    /// Ends the admission of fold <paramref name="operationId"/>, which was given up. Complete only
    /// once it is cleared in storage; idempotent, and a no-op for any other fold's admission.
    /// </summary>
    /// <param name="operationId">The fold's operation id.</param>
    Task EndFoldAdmissionAsync(string operationId);

    /// <summary>
    /// Clears an in-flight slot-migration record on this shard without
    /// promoting its slots into the permanent moved-away map, restoring the
    /// shard to the state it had before the migration began.
    /// <para>
    /// Used by the consolidation coordinator to honour a cancel at a boundary
    /// strictly before the routing map flips.
    /// <see cref="CompleteSplitAsync"/> is not usable there: it retires the
    /// slots permanently, which is exactly the record an abandoned operation
    /// must not leave behind. No-op when no migration is in flight; throws
    /// <see cref="InvalidOperationException"/> once the migration has reached
    /// the reject phase, at which point it is no longer reversible.
    /// </para>
    /// </summary>
    Task AbortSplitAsync();

    /// <summary>
    /// Returns <c>true</c> if this shard is currently donating slots through an adaptive split or consolidation fold.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> because the implementation is a
    /// pure synchronous read of the single <c>state.State.SplitInProgress</c>
    /// reference wrapped in <see cref="Task.FromResult{TResult}(TResult)"/> with
    /// zero awaits and zero state mutation - it cannot race any other in-flight
    /// turn. This completes the interleaved set that the split and healing
    /// coordinators fan out per shard and then await together:
    /// <c>HotShardMonitorGrain.RunSamplingPassAsync</c> and
    /// <c>ShardHealingOrchestratorGrain.ObserveLoadAsync</c> each dispatched
    /// separate hotness, pending-bulk and split probes across every shard
    /// (since folded into <see cref="GetSamplingStatusAsync"/>), awaiting each
    /// set with a separate <c>Task.WhenAll</c>. While this member alone lacked
    /// the attribute it
    /// queued behind long non-reentrant turns on a busy shard until the 30s
    /// response timeout fired, and because the fan-out is awaited with
    /// <c>Task.WhenAll</c> that one shard's timeout aborted sampling for the
    /// whole tree - so hot-shard detection stopped exactly when load was
    /// highest, and splitting never ran to relieve it (see issue 2262).
    /// </para>
    /// <para>
    /// Interleaving is safe here for a reason that does <em>not</em> extend to
    /// <c>GetAsync</c>, <c>ExistsAsync</c>, or <c>GetManyAsync</c>, which are
    /// deliberately NOT interleaved. The hazard documented on those members is
    /// that read traversal performs <em>multiple non-atomic reads</em> of
    /// shard-root routing state <em>across awaits</em>, so an interleaved
    /// promotion or move-away publish can land between two of them and yield a
    /// self-inconsistent view. This member has no "between": it is one read of
    /// one reference field, and a reference read is atomic, so an interleaved
    /// caller observes either the old record or the new one and never a
    /// partially-published one. That distinction - read shape, not which state
    /// is touched - is the same one that already licenses
    /// <see cref="GetRootNodeRefAsync"/> to interleave a read of the very
    /// routing slots <c>GetAsync</c> is protected for.
    /// </para>
    /// <para>
    /// Interleaving does narrow a staleness window: a caller can observe a
    /// <c>SplitInProgress</c> transition up to one <c>WriteShardStateAsync</c>
    /// earlier than a queued caller would, because each assignment in
    /// <c>ShardRootGrain.Split</c> precedes its persisting await. No caller
    /// depends on the wider window. Every consumer treats this probe as
    /// advisory: the two monitors above and <c>TreeReshardGrain</c> use it as a
    /// heuristic in-flight count, and the two mutual-exclusion callers
    /// (<c>TreeShardSplitGrain</c> and <c>TreeShardConsolidationGrain</c>) say
    /// so in source and re-validate atomically inside
    /// <see cref="BeginSplitAsync"/>, which is non-reentrant precisely so that
    /// the check and the write happen in one turn and no caller-side
    /// check-then-act window can slip between them. The mutual-exclusion
    /// invariant never rested on this read, so interleaving it cannot weaken
    /// the invariant.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<bool> IsSplittingAsync();

    /// <summary>
    /// Returns the physical shard index this shard's in-flight migration is
    /// shadow-writing into - the target of an adaptive split, or the survivor of
    /// an online consolidation it is donating to - or <see langword="null"/>
    /// when no migration is in flight.
    /// <para>
    /// A migration's record lives only on its source, while its target is in
    /// the routing map from the split's swap onwards and still receives the
    /// final drain until the source's record clears. A consolidation reads this
    /// across every shard so it never folds away a shard some other migration
    /// still owes writes to.
    /// </para>
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the
    /// same reason as <see cref="IsSplittingAsync"/>: a pure synchronous read of
    /// the single <c>state.State.SplitInProgress</c> reference with no awaits
    /// and no mutation.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<int?> GetMigrationTargetShardIndexAsync();

    /// <summary>
    /// Strongly-consistent variant of <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.CountAsync()"/> for use by
    /// <c>ILattice.CountAsync</c>. Returns the live key count plus the set of
    /// virtual slots this shard filtered out because they have been (or are
    /// being) moved to another physical shard by an adaptive split.
    /// The orchestrator uses <see cref="ShardCountResult.MovedAwaySlots"/> to
    /// query the new owners for the missing slots and produce a consistent
    /// total even mid-split.
    /// </summary>
    Task<ShardCountResult> CountWithMovedAwayAsync();

    /// <summary>
    /// Work-bounded form of <see cref="CountWithMovedAwayAsync"/>: counts a
    /// bounded number of leaves, then returns so the non-reentrant shard is
    /// released.
    /// <para>
    /// Drive it by re-calling with the previous batch's
    /// <see cref="ShardCountWithMovedAwayPage.ResumeFromInclusive"/> until it
    /// comes back <see langword="null"/>. Sum
    /// <see cref="ShardCountWithMovedAwayPage.Count"/> and <b>union</b>
    /// <see cref="ShardCountWithMovedAwayPage.MovedAwaySlots"/> across batches;
    /// taking only the last batch's slot set would silently lose slots
    /// observed earlier in the walk (issue 1971).
    /// </para>
    /// </summary>
    Task<ShardCountWithMovedAwayPage> CountWithMovedAwayBoundedAsync(string? resumeFromInclusive);

    /// <summary>
    /// Returns the number of live (non-tombstoned) keys in this shard whose
    /// virtual slot is in <paramref name="sortedSlots"/>. Used by
    /// <c>ILattice.CountAsync</c> after detecting a topology change to count
    /// only the entries that moved to this shard during a split, without
    /// double-counting the shard's pre-existing data.
    /// </summary>
    /// <param name="sortedSlots">
    /// Virtual slots to count, in ascending order. Used by binary search on
    /// the leaf hot path; pre-sorting is the caller's responsibility.
    /// </param>
    /// <param name="virtualShardCount">
    /// Virtual shard count used to compute the slot for each key; must match
    /// the value used elsewhere in the tree's routing.
    /// </param>
    Task<int> CountForSlotsAsync(int[] sortedSlots, int virtualShardCount);

    /// <summary>
    /// Like <see cref="CountForSlotsAsync(int[], int)"/>, but additionally
    /// restricts the count to keys in the half-open range
    /// [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>).
    /// A <see langword="null"/> bound is unbounded on that side. Both the
    /// per-slot ownership filter and the range bound must hold for a key to
    /// count, so the post-split ranged total stays exact against the
    /// authoritative <see cref="ShardMap"/>.
    /// </summary>
    Task<int> CountForSlotsAsync(int[] sortedSlots, int virtualShardCount, string? startInclusive, string? endExclusive);

    /// <summary>
    /// Work-bounded form of
    /// <see cref="CountForSlotsAsync(int[], int, string?, string?)"/>: counts a
    /// bounded number of leaves, then returns so the non-reentrant shard is
    /// released. Drive it by re-calling with the previous batch's
    /// <see cref="ShardCountPage.ResumeFromInclusive"/> as
    /// <paramref name="startInclusive"/> until it comes back
    /// <see langword="null"/>, then sum the batches. It also stops once the
    /// walk is past <paramref name="endExclusive"/>, so a bounded range no
    /// longer costs a walk to the end of the chain (issue 1971).
    /// </summary>
    Task<ShardCountPage> CountForSlotsBoundedAsync(
        int[] sortedSlots, int virtualShardCount, string? startInclusive, string? endExclusive);

    /// <summary>
    /// Returns a page of live keys in this shard whose virtual slot is in
    /// <paramref name="sortedSlots"/>, in sorted order, filtered to the
    /// [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) range.
    /// Used by <c>ILattice.KeysAsync</c> to fetch slot-restricted entries
    /// from a new owner after detecting a topology change mid-scan.
    /// Pagination semantics match <see cref="GetSortedKeysBatchAsync"/>.
    /// </summary>
    /// <remarks>
    /// Unlike <see cref="GetSortedKeysBatchAsync"/>, this method does <em>not</em>
    /// apply the shard's <c>MovedAwaySlots</c> filter - the caller has explicitly
    /// asked for these slots and is responsible for routing to the correct owner
    /// based on the latest <see cref="ShardMap"/>. The returned
    /// <see cref="KeysPage.MovedAwaySlots"/> is always <c>null</c>.
    /// </remarks>
    Task<KeysPage> GetSortedKeysBatchForSlotsAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken,
        int[] sortedSlots,
        int virtualShardCount,
        Orleans.Lattice.LatticePredicateNode? predicate = null,
        string? resumeFromKey = null);

    /// <summary>
    /// Returns a page of live key-value entries in this shard whose virtual slot
    /// is in <paramref name="sortedSlots"/>, in sorted key order, filtered to the
    /// [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) range.
    /// Used by <c>ILattice.EntriesAsync</c> to fetch slot-restricted entries
    /// from a new owner after detecting a topology change mid-scan.
    /// Pagination semantics match <see cref="GetSortedEntriesBatchAsync"/>.
    /// </summary>
    /// <remarks>
    /// Unlike <see cref="GetSortedEntriesBatchAsync"/>, this method does <em>not</em>
    /// apply the shard's <c>MovedAwaySlots</c> filter - the caller has explicitly
    /// asked for these slots and is responsible for routing to the correct owner
    /// based on the latest <see cref="ShardMap"/>. The returned
    /// <see cref="EntriesPage.MovedAwaySlots"/> is always <c>null</c>.
    /// </remarks>
    Task<EntriesPage> GetSortedEntriesBatchForSlotsAsync(
        string? startInclusive,
        string? endExclusive,
        int pageSize,
        string? continuationToken,
        int[] sortedSlots,
        int virtualShardCount,
        Orleans.Lattice.LatticePredicateNode? predicate = null,
        string? resumeFromKey = null);

    // ==========================================================================
    //  Online shadow-forwarding primitive
    // ==========================================================================
    //  Used by the coordinator that drives an online copy between physical
    //  trees (e.g. online resize). During the operation, each last-writer-wins
    //  mutation on this shard (not a typed CRDT delta or a bulk append) is
    //  mirrored in parallel to the shard with the same index on the
    //  destination tree. Immediately before the registry alias is
    //  atomically swapped, the shard starts rejecting new operations with
    //  StaleTreeRoutingException so the caller's LatticeGrain can refresh
    //  its cached routing snapshot and retry against the destination tree.
    //  The transitions are idempotent under a matching operationId and
    //  refused under a mismatched one.

    /// <summary>
    /// Transitions this shard into the <see cref="ShadowForwardPhase.Draining"/>
    /// phase, mirroring each of its last-writer-wins mutations (not a typed CRDT
    /// delta or a bulk append) to the shard with the same index on
    /// <paramref name="destinationPhysicalTreeId"/>. Idempotent for a matching
    /// <paramref name="operationId"/> - repeated calls are no-ops. Refused with
    /// <see cref="InvalidOperationException"/> if the shard is already in a
    /// shadow-forward lifecycle under a different <paramref name="operationId"/>.
    /// </summary>
    /// <param name="destinationPhysicalTreeId">Destination physical tree ID
    /// whose same-indexed shard receives every mirrored mutation.</param>
    /// <param name="operationId">Coordinator-supplied operation ID. Used for
    /// idempotent re-entry and to refuse interference from a stale coordinator.</param>
    /// <param name="logicalTreeId">User-visible logical tree ID. Stamped into
    /// <see cref="StaleTreeRoutingException.LogicalTreeId"/> when the shard
    /// later transitions to <see cref="ShadowForwardPhase.Rejecting"/>, so
    /// callers receive the correct tree name to refresh. May be an empty
    /// string, in which case the physical tree ID is used as a fallback.</param>
    Task BeginShadowForwardAsync(string destinationPhysicalTreeId, string operationId, string logicalTreeId);

    /// <summary>
    /// Transitions this shard from <see cref="ShadowForwardPhase.Draining"/>
    /// to <see cref="ShadowForwardPhase.Drained"/>. Called by the coordinator
    /// after the background drain for this shard has completed. Mutation
    /// forwarding continues until <see cref="EnterRejectingAsync"/> is called.
    /// Idempotent; refused with <see cref="InvalidOperationException"/> on an
    /// <paramref name="operationId"/> mismatch.
    /// </summary>
    Task MarkDrainedAsync(string operationId);

    /// <summary>
    /// Transitions this shard into <see cref="ShadowForwardPhase.Rejecting"/>.
    /// Called by the coordinator immediately before the registry alias is
    /// atomically redirected to the destination tree, so no router whose
    /// cached alias predates the swap can read this shard once the destination
    /// has taken a write. Subsequent operations against this shard throw
    /// <see cref="StaleTreeRoutingException"/>; an operation already past the
    /// gate is still mirrored to the destination. Idempotent; refused with
    /// <see cref="InvalidOperationException"/> on an
    /// <paramref name="operationId"/> mismatch.
    /// </summary>
    Task EnterRejectingAsync(string operationId);

    /// <summary>
    /// Returns this shard from <see cref="ShadowForwardPhase.Rejecting"/> to
    /// <see cref="ShadowForwardPhase.Drained"/>, so it serves and mirrors again.
    /// Called by the coordinator only when the alias swap that
    /// <see cref="EnterRejectingAsync"/> fenced for did not happen - the
    /// registry refused or failed it - so the tree does not stay unavailable
    /// until the swap is retried. Safe because a rejecting shard accepts
    /// nothing it does not also mirror, so it and the destination still hold
    /// the same data. A no-op
    /// when the shard is not rejecting or has no shadow-forward state;
    /// refused with <see cref="InvalidOperationException"/> on an
    /// <paramref name="operationId"/> mismatch.
    /// </summary>
    Task ExitRejectingAsync(string operationId);

    /// <summary>
    /// Returns the physical tree this shard mirrors every mutation to while an
    /// online resize copies its tree (draining, drained, or fenced - including
    /// once the resize has soft-deleted the copy, until it is purged), or
    /// <see langword="null"/> when it mirrors nowhere. An
    /// atomic-write saga bound to this shard's copy asks it when the logical
    /// tree has moved to another copy before the saga's decision: a copy that
    /// mirrors into the copy the tree moved to keeps the saga bound, so its batch
    /// commits whole on both copies, whereas re-binding would leave the batch's
    /// prepares orphaned on this copy for a resize undo to re-expose (issue
    /// #4369). Read-only, and answered whatever the shard's fence.
    /// </summary>
    Task<string?> GetMirrorDestinationAsync();

    /// <summary>
    /// Returns the operation id of the shadow-forward this shard currently
    /// participates in, in any phase, or <see langword="null"/> when it carries
    /// none. Read-only. A restore that reuses a retired copy as its shadow asks
    /// every shard of that copy, so a marker an earlier resize of the copy left
    /// behind is found and cleared (under its own id, through
    /// <see cref="ClearShadowForwardAsync"/>) before the copy goes live again
    /// (issue #6390).
    /// </summary>
    Task<string?> GetShadowForwardOperationIdAsync();

    /// <summary>
    /// Clears this shard's shadow-forward state entirely. Used by the
    /// coordinator during undo, or at the end of the operation once the
    /// destination tree has fully taken over and the source is about to be
    /// torn down. Idempotent; refused with <see cref="InvalidOperationException"/>
    /// if the persisted state has a different <paramref name="operationId"/>
    /// (so a stale coordinator cannot wipe a newer operation's state).
    /// </summary>
    Task ClearShadowForwardAsync(string operationId);

    // ==========================================================================
    //  Restore shadow-cutover - retained-previous-tree redirect primitive
    // ==========================================================================

    /// <summary>
    /// Marks this shard's physical tree as retained-but-superseded by a
    /// shadow-cutover restore, redirecting logical-alias-routed traffic to
    /// <paramref name="destinationPhysicalTreeId"/>. After this call a
    /// logical-routed operation on this shard throws
    /// <see cref="StaleTreeRoutingException"/> so a stale routing activation
    /// self-heals onto the destination tree; direct-physical access (the
    /// revert path reading this tree by its physical ID) and internal
    /// maintenance keep reading the retained snapshot. Idempotent for a
    /// matching <paramref name="operationId"/>; a call under a different
    /// <paramref name="operationId"/> overwrites the redirect (a newer restore
    /// supersedes an older one).
    /// </summary>
    /// <param name="destinationPhysicalTreeId">Physical tree ID that now owns
    /// the logical alias.</param>
    /// <param name="operationId">Restore operation ID installing the redirect.</param>
    /// <param name="logicalTreeId">User-visible logical tree ID whose alias was
    /// redirected. Stamped into the thrown
    /// <see cref="StaleTreeRoutingException.LogicalTreeId"/>. May be empty, in
    /// which case the physical tree ID is used as a fallback.</param>
    Task MarkRetainedRedirectAsync(string destinationPhysicalTreeId, string operationId, string logicalTreeId);

    /// <summary>
    /// Clears a redirect previously installed by
    /// <see cref="MarkRetainedRedirectAsync"/>. Idempotent: clearing when no
    /// redirect is present is a no-op. Refused with
    /// <see cref="System.InvalidOperationException"/> when a redirect exists
    /// under a different <paramref name="operationId"/>, so a stale coordinator
    /// cannot clear a newer restore's redirect.
    /// </summary>
    /// <param name="operationId">Restore operation ID that installed the
    /// redirect being cleared.</param>
    Task ClearRetainedRedirectAsync(string operationId);

    /// <summary>
    /// Clears only redirects owned by <paramref name="operationId"/>, leaving
    /// another operation's redirects intact and restoring any displaced prior
    /// redirect. Used to roll back a partially
    /// installed alias fence, including shards the install never reached.
    /// </summary>
    Task ClearRetainedRedirectIfOwnedAsync(string operationId);

    /// <summary>
    /// Releases a redirect installed by <see cref="MarkRetainedRedirectAsync"/>
    /// for traffic routed through <paramref name="logicalTreeId"/>, whichever
    /// operation installed it, because that logical tree now resolves to this
    /// shard's tree again (an explicit alias back onto it). A no-op when no
    /// redirect is present or the redirect belongs to another logical tree; never
    /// throws on an operation mismatch, unlike <see cref="ClearRetainedRedirectAsync"/>.
    /// </summary>
    /// <param name="logicalTreeId">The logical tree whose alias now resolves to this shard's tree.</param>
    Task ReleaseRetainedRedirectAsync(string logicalTreeId);

    // ==========================================================================
    //  Saga prepare/commit-broadcast terminal-mark primitive
    // ==========================================================================
    //  Used by AtomicWriteGrain to broadcast a single linearization mark to
    //  every WAL shard a SetManyAtomicAsync saga touched, after every
    //  prepare-phase per-key write has appended (with IsPrepared=true) to
    //  the per-shard WAL. Exactly one TxCommit (or TxAbort) per touched
    //  shard, never per-key. Composes with shadow-forwarding so a shard
    //  in a migration window mirrors the terminal mark to its destination
    //  in the same call shape as a normal mutation.

    /// <summary>
    /// Appends a single saga-terminal mark to this shard's per-shard WAL
    /// - a <see cref="MutationKind.TxCommit"/> when
    /// <paramref name="committed"/> is <c>true</c>, otherwise a
    /// <see cref="MutationKind.TxAbort"/>. The mark surfaces to every leaf
    /// on this shard via the WAL replay path and flips (or drops) every
    /// pending-transaction entry under the matching
    /// <paramref name="transactionId"/>. Exactly one terminal mark per
    /// touched shard per saga; the saga's commit-broadcast loop fans out
    /// in parallel across every shard the prepare phase touched.
    /// Idempotent: re-appending the same terminal mark on a shard that
    /// has already seen one is a no-op via the leaf-side recently-terminal
    /// dedup set.
    /// </summary>
    /// <param name="transactionId">
    /// The saga's persisted transaction id (matching every
    /// prepare-phase per-key emit's
    /// <see cref="LatticeMutation.TransactionId"/>).
    /// </param>
    /// <param name="committed">
    /// <c>true</c> to flip every pending-tx entry under the matching id
    /// into the visible projection (<see cref="MutationKind.TxCommit"/>);
    /// <c>false</c> to drop every pending-tx entry without it ever
    /// becoming visible (<see cref="MutationKind.TxAbort"/>).
    /// </param>
    /// <param name="cancellationToken">
    /// Cooperative cancellation for the WAL append. Cancellation does
    /// not roll back a successfully-appended terminal mark - by then the
    /// linearization decision has been published to the WAL.
    /// </param>
    /// <param name="committedValues">
    /// Optional cross-migration LWW backstop payload. When non-null and
    /// <paramref name="committed"/> is <c>true</c>, the shard root groups the
    /// dictionary by leaf grain id (via the per-key traversal used by
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.SetAsync(string, byte[])"/>) and passes each leaf its subset to
    /// <see cref="Orleans.Lattice.BPlusTree.IBPlusLeafGrain.ApplyTxTerminalAsync"/>. The leaf applies
    /// the values as a LWW-safe write only when it holds no pending bucket
    /// under <paramref name="transactionId"/> - i.e. when a prepare-phase
    /// shadow-forward was dropped by a mid-saga shard-split / drain race.
    /// The dictionary is also threaded through the shadow-forward and
    /// split-shadow-forward mirrors so every destination shard observes
    /// the backstop alongside its own per-shard terminal. Passing
    /// <c>null</c> matches the pre-backstop call shape and remains
    /// supported for wire compatibility.
    /// </param>
    /// <param name="inlineWalAppend">
    /// When <c>true</c> (the default), the shard appends the
    /// constructed terminal-mark <see cref="WalRecord"/> to its WAL
    /// partition before returning - the historical durability shape
    /// every direct caller (cross-cluster replay, shadow-forward,
    /// retroactive prepared-mutation sweep, unit tests) relies on.
    /// When <c>false</c>, the shard builds the record but does not
    /// write it; the record is returned to the caller, which is
    /// expected to durably persist it (e.g. by batching across every
    /// touched shard in one <see cref="Orleans.Lattice.BPlusTree.Grains.ICommitLogWriter.AppendManyAsync"/>
    /// call). Only the saga coordinator
    /// (<see cref="Orleans.Lattice.BPlusTree.Grains.AtomicWriteGrain"/>)
    /// opts out, because it is the unique caller that has every
    /// touched shard's record in hand and can collapse the per-shard
    /// serialised WAL fan-out into a per-partition batched dispatch.
    /// The saga still awaits the batched write before returning to
    /// its own caller, so the WAL durability invariant is preserved.
    /// </param>
    /// <returns>
    /// The constructed terminal-mark <see cref="WalRecord"/> when
    /// <paramref name="inlineWalAppend"/> is <c>false</c> and the shard
    /// has not written it; otherwise <c>null</c>. The shard always
    /// returns <c>null</c> when the WAL adapter is not registered
    /// (single-node / unit-test path), because there is nothing for
    /// the caller to persist.
    /// </returns>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/>: terminals of sagas sharing this shard
    /// run concurrently with one another and with writes, rather than queueing as
    /// serial turns. The shard root's quiesce guard still keeps each one atomic
    /// against its serial turns - split, fold and resize transitions - as it does a
    /// point write, and never refuses one.
    /// </remarks>
#pragma warning disable ORLEANS0113 // Token position and [Id] pin the pre-10.4 wire format.
    [AlwaysInterleave]
    Task<WalRecord?> AppendTxTerminalAsync(
        Guid transactionId,
        bool committed,
        IReadOnlyDictionary<string, byte[]>? committedValues = null,
        CancellationToken cancellationToken = default,
        [Id(4)] bool inlineWalAppend = true);
#pragma warning restore ORLEANS0113

    /// <summary>
    /// As <see cref="AppendTxTerminalAsync(Guid, bool, IReadOnlyDictionary{string, byte[]}?, CancellationToken, bool)"/>
    /// for a commit that carries values and appends the terminal itself, and also says which shard
    /// needs the values of the slots this one is moving or has moved (issue #6991). A batch resolves
    /// the owners of its keys once. If a split or a merge begins or finishes after that, this answer
    /// is how it learns where the values belong now.
    /// </summary>
    /// <param name="transactionId">The saga's transaction id.</param>
    /// <param name="committedValues">The values.</param>
    /// <param name="virtualShardCount">The virtual shard count of the map the owners were resolved by.</param>
    /// <param name="cancellationToken">Cooperative cancellation.</param>
    /// <exception cref="InvalidOperationException">
    /// This shard's records count slots differently from <paramref name="virtualShardCount"/>.
    /// </exception>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/>, and atomic against the shard root's serial turns, so
    /// no slot changes hands between storing the values and answering.
    /// </remarks>
    [AlwaysInterleave]
    Task<TxTerminalAnswer> AppendTxTerminalAsync(
        Guid transactionId,
        IReadOnlyDictionary<string, byte[]> committedValues,
        int virtualShardCount,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns this shard's transitive split-forward destination set -
    /// the union of (a) the in-flight split's
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardSplitInProgress.ShadowTargetShardIndex"/> when one
    /// is recorded and (b) every distinct value in
    /// <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.MovedAwaySlots"/>, with this shard's
    /// own index excluded. Used by the saga's commit-broadcast loop and
    /// by the cross-cluster replication-apply path to pre-resolve the
    /// transitive closure of split destinations before fanning out
    /// terminal marks in parallel, so a deep cascading-split chain does
    /// not collapse into an unbounded recursive RPC depth on the
    /// receiving shard root. Returns an empty list when this shard has
    /// never shadow-forwarded any prepared writes (no in-flight split
    /// recorded and an empty moved-away-slots map).
    /// </summary>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/>, and atomic against the shard root's
    /// serial turns, as <see cref="AppendTxTerminalAsync"/>.
    /// </remarks>
    [AlwaysInterleave]
    Task<List<int>> GetSplitForwardTargetsAsync();

    /// <summary>
    /// As <see cref="GetSplitForwardTargetsAsync"/>, and also names the shard that receives each of
    /// <paramref name="slots"/> this shard is moving or has moved. A saga uses it to send a shard
    /// that owns none of its keys only the values of the keys that shard is about to own
    /// (issue #6991). Returns <see langword="null"/> when this shard's records count slots
    /// differently from <paramref name="virtualShardCount"/>.
    /// </summary>
    /// <param name="slots">The virtual slots of the saga's keys.</param>
    /// <param name="virtualShardCount">The virtual shard count <paramref name="slots"/> were computed under.</param>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/>, and atomic against the shard root's
    /// serial turns, as <see cref="AppendTxTerminalAsync"/>.
    /// </remarks>
    [AlwaysInterleave]
    Task<SplitForwardReport?> GetSplitForwardSlotsAsync(int[] slots, int virtualShardCount);

    // ==========================================================================
    //  Compaction dirty-leaf fast-path primitive
    // ==========================================================================
    //  Used by TombstoneCompactionGrain to skip activating leaves with no
    //  recent deletes. The shard root populates an in-state dirty set as
    //  Delete mutations route through SetAsync/DeleteAsync/DeleteRangeAsync;
    //  the coordinator pulls a snapshot at the start of each shard's first
    //  batch and clears it (HLC-gated) when the shard's walk completes, so
    //  deletes that arrive mid-pass are retained for the next pass.

    /// <summary>
    /// Returns the current dirty-leaves set for this shard - the leaf grain
    /// ids that have observed at least one routed <c>Delete</c> mutation
    /// since the most recent successful drain - paired with the HLC
    /// watermark at the moment of capture. The compaction coordinator
    /// walks the returned leaves directly instead of activating every
    /// leaf in the shard's chain. An empty list with a zero
    /// <see cref="DirtyLeavesSnapshot.ObservedAdvance"/> signals the
    /// coordinator to fall back to the legacy chain walk; the leaf-walk
    /// fallback then exercises the fast path on the next pass once the
    /// shard root has accumulated dirty signal.
    /// </summary>
    Task<DirtyLeavesSnapshot> GetDirtyLeavesSinceLastCompactionAsync();

    /// <summary>
    /// Drains the shard-root dirty-leaves set up to (and including) the
    /// HLC watermark <paramref name="advance"/>. Entries whose recorded
    /// mark HLC compares as less-than-or-equal to <paramref name="advance"/>
    /// are removed; entries marked with a strictly greater HLC are
    /// preserved so the next compaction pass picks them up. Persists the
    /// new <see cref="Orleans.Lattice.BPlusTree.State.ShardRootState.LastDirtyAdvance"/> watermark
    /// alongside the trimmed dictionary in a single state write.
    /// Idempotent: a second call with the same or earlier watermark is
    /// a no-op.
    /// </summary>
    /// <param name="advance">The HLC watermark observed by the
    /// coordinator's snapshot. Entries marked at or before this HLC
    /// are removed.</param>
    Task ClearDirtyLeavesUpToAsync(HybridLogicalClock advance);

    /// <summary>
    /// Re-marks <paramref name="leafId"/> dirty with an HLC strictly greater
    /// than <paramref name="above"/>, so a subsequent
    /// <see cref="ClearDirtyLeavesUpToAsync"/> called with that same watermark
    /// preserves the entry instead of trimming it.
    /// <para>
    /// This is the seam that lets the compaction coordinator advance past a
    /// leaf it could not compact without discarding the one signal that says
    /// the leaf still needs compacting. The coordinator drains the shard's
    /// dirty set at the watermark it observed when the pass began, and that
    /// drain removes every entry marked at-or-before it - including the
    /// blocker's own mark. Lifting the blocker above the watermark first turns
    /// "skip it" into "skip it and keep asking", which is the difference
    /// between a shard that reports success while silently forgetting the leaf
    /// the exercise exists to reclaim and one that keeps reporting the skip
    /// every pass.
    /// </para>
    /// <para>
    /// The mark is raised in memory and persisted by the next state write, in
    /// exactly the same way as a mark raised by routed <c>Delete</c> traffic;
    /// the coordinator's drain is itself such a write, so the retained mark is
    /// normally persisted by the very call that would otherwise have removed
    /// it. The durability bound is therefore unchanged from
    /// <c>MarkLeafDirtyAsync</c>: an unclean shutdown before the next write can
    /// lose the mark, and the legacy chain walk rediscovers the leaf.
    /// </para>
    /// </summary>
    /// <param name="leafId">The leaf whose dirty mark must survive the drain.</param>
    /// <param name="above">The watermark the caller is about to drain to. The
    /// resulting mark is strictly greater than this value. An existing mark is
    /// never lowered: if the leaf already carries a higher one, that mark is
    /// kept, which satisfies the same guarantee.</param>
    Task RetainDirtyLeafAsync(GrainId leafId, HybridLogicalClock above);

    /// <summary>
    /// Removes a stale compaction nomination only after a complete, bounded
    /// traversal of current routing proves <paramref name="leafId"/> unreachable.
    /// Returns false for a routed leaf or an inconclusive traversal. Does not
    /// activate, clear or admit the leaf. Storage and routing faults propagate.
    /// </summary>
    Task<bool> DiscardUnroutedDirtyLeafAsync(GrainId leafId);

    /// <summary>
    /// Engages a durable write fence on this shard for the cross-cluster saga
    /// <paramref name="sagaId"/>. While engaged, every mutation routed through
    /// this shard is refused with a
    /// <see cref="Orleans.Lattice.LatticeWriteFencedException"/> until the
    /// fence is lifted or <paramref name="deadlineTicks"/> (an absolute UTC
    /// tick) passes, whichever comes first; reads are unaffected. Idempotent:
    /// a re-engage for the same saga refreshes the deadline; an engage for a
    /// different saga while one is already engaged is refused so a fence cannot
    /// be silently reassigned mid-cutover.
    /// </summary>
    /// <param name="sagaId">Identifier of the saga engaging the fence.</param>
    /// <param name="deadlineTicks">Absolute UTC tick at which the fence self-lifts.</param>
    Task EngageWriteFenceAsync(string sagaId, long deadlineTicks);

    /// <summary>
    /// Lifts the write fence previously engaged for <paramref name="sagaId"/>.
    /// Idempotent: lifting an already-lifted fence, or a fence engaged by a
    /// different saga, is a no-op so a late terminal decision cannot clear a
    /// newer fence.
    /// </summary>
    /// <param name="sagaId">Identifier of the saga whose fence to lift.</param>
    Task LiftWriteFenceAsync(string sagaId);

    /// <summary>
    /// Reports whether this shard currently refuses writes because a
    /// write fence is engaged and its deadline has not yet passed.
    /// </summary>
    Task<bool> IsWriteFencedAsync();

    /// <summary>
    /// Every key this shard's leaves hold a prepare for under
    /// <paramref name="transactionId"/> (issue #4522), mapped to its original
    /// prepare stamp when the prepare is a marked last-writer-wins prepare, or
    /// to <see langword="null"/> when it is not (see
    /// <see cref="IBPlusLeafGrain.GetOriginalPrepareStampsAsync"/>). The saga
    /// coordinator calls it after its prepares so its committed-values backstop
    /// can be applied at each key's own stamp.
    /// <para>
    /// Without <paramref name="exhaustive"/> it reads the leaves this activation
    /// recorded the saga's prepares reaching, an in-memory record a
    /// reactivation loses, so a key can be missing from the answer. With
    /// <paramref name="exhaustive"/> it reads every leaf of the shard's chain,
    /// whose buckets are replayed from the write-ahead log, so a prepare that
    /// landed on this shard is never missed. The coordinator escalates to it
    /// only for keys the first pass did not find.
    /// </para>
    /// </summary>
    /// <param name="transactionId">The saga whose prepares to read.</param>
    /// <param name="exhaustive">Whether to read every leaf of the shard.</param>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/>, and atomic against the shard root's
    /// serial turns, as <see cref="AppendTxTerminalAsync"/>; the exhaustive pass's
    /// chain walk therefore never overlaps a split or fold transition.
    /// </remarks>
    [AlwaysInterleave]
    Task<Dictionary<string, HybridLogicalClock?>> GetOriginalPrepareStampsAsync(Guid transactionId, bool exhaustive);

    /// <summary>
    /// Arms or lifts this shard's receiver bootstrap read fence (issue #4526),
    /// durably. While armed, every read of the shard - the method set
    /// <c>ShardRootGrain.IsBootstrapFencedMethod</c> names - is refused with
    /// <see cref="LatticeTreeBootstrappingException"/>, and the shard refuses to
    /// open a split or consolidation. Writes are unaffected. Idempotent.
    /// </summary>
    /// <param name="fenced"><see langword="true"/> to arm the fence, <see langword="false"/> to lift it.</param>
    Task SetBootstrapReadFenceAsync(bool fenced);

    /// <summary>
    /// Raises the bootstrap drop-floor epoch this shard enforces (issue #4549)
    /// and returns once every replicated write it admitted under an older epoch
    /// has finished its leaf merge. From then on it refuses a replicated write
    /// stamped with an older epoch with
    /// <see cref="ReplicationFloorAdmissionStaleException"/>. The epoch is not
    /// lowered; it lives in this activation, and a later activation reads it
    /// from the tree registry, which the caller raises first.
    /// </summary>
    /// <param name="epoch">The floor epoch to enforce.</param>
    Task ArmReplicationFloorEpochAsync(long epoch);

    /// <summary>
    /// Reports whether this shard's receiver bootstrap read fence is armed
    /// (issue #4526).
    /// </summary>
    /// <remarks>
    /// <see cref="AlwaysInterleaveAttribute"/>: a single in-memory field read that a
    /// resize undo fans out across every shard. Serial, it queued behind the
    /// point-write quiesce drain of a busy shard and timed out, stalling the undo
    /// (issue #6727). An interleaved read during
    /// <see cref="SetBootstrapReadFenceAsync"/> sees the new value before it is
    /// persisted; an arm is visible early, which only refuses an undo (fail
    /// closed), and a lift is visible only once the drain has finished.
    /// </remarks>
    [AlwaysInterleave]
    [ReadOnly]
    Task<bool> IsBootstrapReadFencedAsync();

    /// <summary>
    /// Test-only seam: requests that the grain runtime collect this
    /// activation by calling <c>DeactivateOnIdle</c> from inside the
    /// grain. Integration tests use this to exercise the post-restart
    /// leaf-cache pre-warm end-to-end: drive reads to build the
    /// leaf-access model, force the activation to deactivate (which
    /// flushes the model to durable storage), then re-acquire the grain
    /// and observe that <see cref="WarmUpAsync"/> primes the leaf caches
    /// the restored model ranks highest. Production callers must not
    /// invoke this; the silo's idle-collection scheduler is the
    /// canonical driver of activation lifetime. Mirrors
    /// <see cref="IBPlusLeafGrain.ForceDeactivateAsync"/>.
    /// </summary>
    Task ForceDeactivateAsync();
}
