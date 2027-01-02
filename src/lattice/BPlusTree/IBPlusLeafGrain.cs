namespace Orleans.Lattice.BPlusTree;

using Orleans.Concurrency;
using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

/// <summary>
/// A leaf node grain in the B+ tree. Stores key-value pairs as
/// <see cref="Primitives.LwwValue{T}"/> entries for monotonic conflict resolution.
/// </summary>
[Alias(TypeAliases.IBPlusLeafGrain)]
internal interface IBPlusLeafGrain : IGrainWithGuidKey
{
    /// <summary>Gets the value for <paramref name="key"/>, or <c>null</c> if absent/tombstoned.</summary>
    Task<byte[]?> GetAsync(string key);

    /// <summary>
    /// Gets the value and its <see cref="Orleans.Lattice.HybridLogicalClock"/> version for
    /// <paramref name="key"/>. Returns a <see cref="VersionedValue"/> with
    /// <c>null</c> value and <see cref="Orleans.Lattice.HybridLogicalClock.Zero"/> version
    /// when the key is absent or tombstoned.
    /// </summary>
    Task<VersionedValue> GetWithVersionAsync(string key);

    /// <summary>Returns <c>true</c> if <paramref name="key"/> exists and is not tombstoned.</summary>
    Task<bool> ExistsAsync(string key);

    /// <summary>
    /// Returns the values for the given <paramref name="keys"/>.
    /// Keys that do not exist or are tombstoned are omitted from the result.
    /// </summary>
    Task<Dictionary<string, byte[]>> GetManyAsync(List<string> keys);

    /// <summary>
    /// Inserts or updates a key-value pair.
    /// Returns a <see cref="SplitResult"/> if the leaf split as a consequence, otherwise <c>null</c>.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> per U9p step 8c-c-iv-c2-iii
    /// so multiple producer turns can run concurrently on the same
    /// activation. Orleans serialises synchronous code between awaits,
    /// so the per-key LWW merge, HLC tick, and projection-hash updates
    /// are race-free; the split state machine is serialised separately
    /// by the per-activation <c>_splitGate</c> documented on
    /// <see cref="Grains.BPlusLeafGrain"/>.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<SplitResult?> SetAsync(string key, byte[] value);

    /// <summary>
    /// Inserts or updates a key-value pair with an absolute expiry
    ///. The entry's <see cref="Orleans.Lattice.Primitives.LwwValue{T}.ExpiresAtTicks"/>
    /// is set to <paramref name="expiresAtTicks"/>; once the current UTC wall
    /// clock passes that value the entry is treated as tombstoned on reads
    /// and reaped by background compaction after the configured grace
    /// period. Pass <c>0</c> to write a non-expiring entry (equivalent to
    /// <see cref="SetAsync(string, byte[])"/>).
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the same reason
    /// as <see cref="SetAsync(string, byte[])"/> - see that overload's
    /// summary for the interleave-safety argument.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<SplitResult?> SetAsync(string key, byte[] value, long expiresAtTicks);

    /// <summary>
    /// Returns the raw persisted entry for <paramref name="key"/> exactly as
    /// stored - including expiry metadata and tombstone flag - or
    /// <c>null</c> if the key has never been written to this leaf. Does
    /// <b>not</b> filter expired entries: this method is used by replication
    /// and split-shadow paths that must forward the authoritative record to
    /// another shard without stripping its TTL. Not for general reads - use
    /// <see cref="GetAsync"/> or <see cref="GetWithVersionAsync"/> instead.
    /// <para>
    /// Returns an <see cref="LwwEntry"/> rather than
    /// <see cref="Orleans.Lattice.Primitives.LwwValue{T}"/> directly because
    /// the Orleans type-alias encoder has a codec-generation race when a
    /// grain-interface signature uses
    /// <c>Task&lt;LwwValue&lt;byte[]&gt;?&gt;</c> - it intermittently emits
    /// malformed alias strings like <c>ol.lwv[[byte[]]]]]</c>. Wrapping in
    /// the flat <see cref="LwwEntry"/> DTO sidesteps the race.
    /// </para>
    /// </summary>
    Task<LwwEntry?> GetRawEntryAsync(string key);

    /// <summary>
    /// Batched variant of <see cref="GetRawEntryAsync(string)"/>. Returns
    /// the raw persisted entry for every key in <paramref name="keys"/>,
    /// with the result list aligned by index with the input list
    /// (so <c>result[i]</c> corresponds to <c>keys[i]</c>). Per-element
    /// semantics match the single-key variant: <c>null</c> if the key
    /// has never been written to this leaf, otherwise the raw record
    /// including expiry metadata and tombstone flag. Does <b>not</b>
    /// filter expired entries.
    /// </summary>
    Task<List<LwwEntry?>> GetRawEntriesAsync(List<string> keys);

    /// <summary>
    /// Returns index-aligned logical rows, including tombstones and expired rows.
    /// Pending values and their metadata are resolved together against one
    /// transaction-decision view, so committed prepares are visible before their
    /// terminals drain. Raw prepare capture must use <see cref="GetRawEntriesAsync"/>.
    /// </summary>
    Task<List<LwwEntry?>> GetVisibleRawEntriesAsync(List<string> keys);

    /// <summary>
    /// Sets <paramref name="key"/> to <paramref name="value"/> only if the key does not
    /// already exist (or is tombstoned). Returns a <see cref="GetOrSetResult"/> containing
    /// the existing value when the key is live, or <c>null</c> existing value when the
    /// write was performed.
    /// </summary>
    Task<GetOrSetResult> GetOrSetAsync(string key, byte[] value);

    /// <summary>
    /// Sets <paramref name="key"/> to <paramref name="value"/> only if the entry's
    /// current <see cref="Orleans.Lattice.HybridLogicalClock"/> matches <paramref name="expectedVersion"/>.
    /// Returns a <see cref="CasResult"/> indicating whether the write was applied.
    /// </summary>
    Task<CasResult> SetIfVersionAsync(string key, byte[] value, HybridLogicalClock expectedVersion);

    /// <summary>
    /// Applies a producer-side typed CRDT delta to <paramref name="key"/>
    /// under the declared <paramref name="mode"/>. The leaf resolves the
    /// matching <see cref="CrdtShape"/> from the registered
    /// <see cref="CrdtShapeRegistry"/>, deserialises <paramref name="deltaBytes"/>
    /// into the typed delta DTO, decodes the current state from
    /// <c>Entries</c> (or constructs an empty
    /// instance when the key is absent), folds the delta into the state
    /// via the shape's <c>MergeDelta</c>, re-serialises the post-merge
    /// state for the legacy byte[] row, appends a single
    /// <see cref="MutationKind.Set"/> WAL record whose
    /// <see cref="WalRecord.Delta"/> slot carries the producer's typed
    /// delta bytes verbatim, and returns the
    /// <see cref="HybridLogicalClock"/> stamped on the committed entry.
    /// <para>
    /// No CAS - CRDT delta merges are convergent under any interleaving,
    /// so a single-shot apply suffices. The returned HLC equals the
    /// committed entry's <see cref="Orleans.Lattice.Primitives.LwwValue{T}.Timestamp"/> and is the
    /// per-key version observable through the existing read path.
    /// </para>
    /// <para>
    /// <see cref="LatticeMergeMode.LwwRegister"/> is rejected with
    /// <see cref="ArgumentException"/> - LWW writes flow through
    /// <see cref="SetAsync(string, byte[])"/> / <see cref="SetIfVersionAsync"/>.
    /// </para>
    /// </summary>
    Task<CrdtApplyResult> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes);

    /// <summary>
    /// Expiry-carrying overload of
    /// <see cref="ApplyCrdtDeltaAsync(string, LatticeMergeMode, byte[])"/> that
    /// stamps a per-entry (whole-key) absolute expiry on the merged CRDT row.
    /// <paramref name="expiresAtTicks"/> is an absolute UTC
    /// <see cref="System.DateTime.Ticks"/> value already resolved on the
    /// handling silo (never a relative TTL), so per-entry lifetimes are not
    /// shifted by client-clock skew and every replica applies the identical
    /// absolute tick.
    /// <para>
    /// The expiry converges across replicas by a max-absolute-ticks join
    /// (refresh-extends-life): the leaf resolves
    /// <c>max(existingExpiry, expiresAtTicks)</c> with <c>0</c> (durable) as
    /// the semilattice bottom, so the fold is commutative, associative, and
    /// idempotent regardless of which write wins the row-level HLC merge. This
    /// deliberately differs from the LWW-TTL path, whose whole value (expiry
    /// included) is resolved last-writer-by-HLC; a CRDT has no single winning
    /// write to carry the expiry, so expiry needs its own independent join.
    /// An <paramref name="expiresAtTicks"/> of <c>0</c> leaves any existing
    /// expiry unchanged.
    /// </para>
    /// </summary>
    /// <param name="key">The key to apply the delta against.</param>
    /// <param name="mode">The CRDT merge mode declaring the delta's typed shape.</param>
    /// <param name="deltaBytes">The JSON-serialised typed delta DTO bytes.</param>
    /// <param name="expiresAtTicks">
    /// Absolute UTC expiry tick to fold onto the merged row, or <c>0</c> to
    /// leave any existing expiry unchanged.
    /// </param>
    Task<CrdtApplyResult> ApplyCrdtDeltaAsync(string key, LatticeMergeMode mode, byte[] deltaBytes, long expiresAtTicks);

    /// <summary>
    /// Inserts or updates multiple key-value pairs.
    /// Returns the last <see cref="SplitResult"/> if any split occurred, otherwise <c>null</c>.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> per U9p step 8c-c-iv-c2-iii.
    /// See <see cref="SetAsync(string, byte[])"/> for the interleave-safety
    /// argument that applies to every mutation-surface method on this
    /// interface (the per-activation <c>_splitGate</c> serialises the
    /// split state machine).
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<SplitResult?> SetManyAsync(List<KeyValuePair<string, byte[]>> entries);

    /// <summary>
    /// Conditional bulk write: commits only the entries whose <b>current</b>
    /// stored value satisfies <paramref name="predicate"/> (the guard),
    /// evaluated once here at write time against each key's committed value.
    /// A key with no live committed value is treated as non-matching and is
    /// skipped. Returns a <see cref="ConditionalSetManyResult"/> carrying the
    /// committed key subset and any resulting <see cref="SplitResult"/>.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the same
    /// interleave-safety reason as <see cref="SetManyAsync"/>.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<ConditionalSetManyResult> SetManyWherePredicateAsync(List<KeyValuePair<string, byte[]>> entries, LatticePredicateNode predicate);

    /// <summary>
    /// Marks <paramref name="key"/> as deleted (tombstone).
    /// Returns <c>true</c> if the key was present and live.
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> per U9p step 8c-c-iv-c2-iii.
    /// See <see cref="SetAsync(string, byte[])"/> for the interleave-safety
    /// argument.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<bool> DeleteAsync(string key);

    /// <summary>
    /// Marks <paramref name="key"/> as deleted (tombstone), like
    /// <see cref="DeleteAsync"/>, and also reports every leaf split the delete
    /// caused so the shard root can link it (issue #3523).
    /// <para>
    /// A split that interleaves with the delete's WAL append can move the key
    /// to a new sibling before its tombstone is applied. The tombstone is then
    /// forwarded to the leaf that declares the key rather than being stored
    /// out of span, and the forwarded merge can divide the receiving leaf; the
    /// returned <see cref="LeafDeleteResult.Split"/> carries that division.
    /// A new method rather than a changed return type, so an older shard root
    /// keeps calling <see cref="DeleteAsync"/> across a rolling upgrade and a
    /// newer one can fall back to it against an older leaf.
    /// </para>
    /// <para>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the
    /// same interleave-safety reason as <see cref="DeleteAsync"/>.
    /// </para>
    /// </summary>
    [AlwaysInterleave]
    Task<LeafDeleteResult> DeleteTrackedAsync(string key);

    /// <summary>
    /// Tombstones all live keys in the range [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>).
    /// Returns a <see cref="RangeDeleteResult"/> containing the number of tombstoned keys
    /// and a <c>PastRange</c> flag indicating whether this leaf has observed any key
    /// <c>&gt;= endExclusive</c>. The shard-root coordinator uses <c>PastRange</c> to
    /// stop walking the leaf chain deterministically on sparse multi-shard trees, where
    /// a leaf may legitimately delete zero keys even when later leaves contain
    /// range-matching entries.
    /// <para>
    /// When <paramref name="predicate"/> is non-<see langword="null"/> the leaf
    /// tombstones only the in-range live keys whose value satisfies the
    /// predicate (evaluated once, here, at write time) and also reports them
    /// on <see cref="RangeDeleteResult.MatchedKeys"/>. The WAL record lists the
    /// tombstoned keys in either case, so replay and replication reproduce exactly that set.
    /// </para>
    /// </summary>
    Task<RangeDeleteResult> DeleteRangeAsync(string startInclusive, string endExclusive, LatticePredicateNode? predicate = null);

    /// <summary>
    /// <see cref="DeleteRangeAsync"/> followed by the leaf's right-sibling pointer
    /// and bounds in one grain turn, so the shard root's bounded range-delete walk
    /// pays one call per leaf instead of two (three on a hop where its work budget
    /// asks it to yield). The link is read after the delete - including any split
    /// it caused - has completed.
    /// </summary>
    Task<LeafRangeDeletePage> DeleteRangeAndNextSiblingAsync(string startInclusive, string endExclusive, LatticePredicateNode? predicate = null);

    /// <summary>
    /// The stamped counterpart of <see cref="DeleteRangeAndNextSiblingAsync"/> (epic
    /// #5605, member 2): the range-delete record is appended under
    /// <paramref name="routing"/>, the tree's range-delete generation the walk's open
    /// intent handed out, so that intent's close fences every page of the walk. A walk
    /// whose append is rejected because the generation was re-claimed fails with an
    /// internal stale-generation exception, before anything is applied, which the shard
    /// root's walk step handles. The existing method stays unstamped (S3).
    /// </summary>
    /// <remarks>Called only while the caller's append-fence gate is open.</remarks>
    Task<LeafRangeDeletePage> DeleteRangeAndNextSiblingStampedAsync(
        string startInclusive,
        string endExclusive,
        LatticePredicateNode? predicate,
        Grains.WalRoutingStamp routing);

    // Stamped leaf write methods (epic #5605, member 2; design note section 2, "Stamped
    // at admission"). Each is the counterpart of an existing write method, called by
    // new code only: the routing stamp is the shard root's routing generation captured
    // in the same step as its phase check, or WalRoutingStamp.None for a leaf-to-leaf
    // hand-off whose receiver appends and applies the write as its own. The existing
    // methods stay unstamped (S3): a write reaching the leaf through one of them was
    // admitted under no routing generation, so it is appended unstamped and reported,
    // never under the leaf's epoch alone. A write rejected because its generation was
    // re-claimed fails with an internal stale-generation exception before anything is
    // applied, which the shard root retries through its phase check.

    /// <summary>The stamped counterpart of <see cref="SetAsync(string, byte[], long)"/>; <paramref name="expiresAtTicks"/> 0 means no expiry.</summary>
    [AlwaysInterleave]
    Task<SplitResult?> SetStampedAsync(string key, byte[] value, long expiresAtTicks, Grains.WalRoutingStamp routing);

    /// <summary>The stamped counterpart of <see cref="GetOrSetAsync"/>.</summary>
    Task<GetOrSetResult> GetOrSetStampedAsync(string key, byte[] value, Grains.WalRoutingStamp routing);

    /// <summary>The stamped counterpart of <see cref="SetIfVersionAsync"/>.</summary>
    Task<CasResult> SetIfVersionStampedAsync(string key, byte[] value, HybridLogicalClock expectedVersion, Grains.WalRoutingStamp routing);

    /// <summary>The stamped counterpart of <see cref="SetManyAsync"/>.</summary>
    [AlwaysInterleave]
    Task<SplitResult?> SetManyStampedAsync(List<KeyValuePair<string, byte[]>> entries, Grains.WalRoutingStamp routing);

    /// <summary>The stamped counterpart of <see cref="SetManyWherePredicateAsync"/>.</summary>
    [AlwaysInterleave]
    Task<ConditionalSetManyResult> SetManyWherePredicateStampedAsync(
        List<KeyValuePair<string, byte[]>> entries,
        LatticePredicateNode predicate,
        Grains.WalRoutingStamp routing);

    /// <summary>The stamped counterpart of <see cref="DeleteAsync"/>.</summary>
    [AlwaysInterleave]
    Task<bool> DeleteStampedAsync(string key, Grains.WalRoutingStamp routing);

    /// <summary>The stamped counterpart of <see cref="DeleteTrackedAsync"/>.</summary>
    [AlwaysInterleave]
    Task<LeafDeleteResult> DeleteTrackedStampedAsync(string key, Grains.WalRoutingStamp routing);

    /// <summary>The stamped counterpart of <see cref="ApplyCrdtDeltaAsync(string, LatticeMergeMode, byte[], long)"/>.</summary>
    Task<CrdtApplyResult> ApplyCrdtDeltaStampedAsync(
        string key,
        LatticeMergeMode mode,
        byte[] deltaBytes,
        long expiresAtTicks,
        Grains.WalRoutingStamp routing);

    /// <summary>The stamped counterpart of <see cref="ApplyCrdtDeltaManyAsync"/>.</summary>
    Task<SplitResult?> ApplyCrdtDeltaManyStampedAsync(
        List<KeyValuePair<string, byte[]>> deltas,
        LatticeMergeMode mode,
        Grains.WalRoutingStamp routing);

    /// <summary>
    /// The stamped counterpart of <see cref="MergeManyAsync"/>. The batch is marked
    /// <see cref="ImmutableAttribute"/> on the terms <see cref="MergeEntriesAsync"/> states.
    /// </summary>
    Task<SplitResult?> MergeManyStampedAsync(
        [Immutable] Dictionary<string, LwwValue<byte[]>> entries,
        bool isCrossShardMigration,
        Grains.WalRoutingStamp routing);

    /// <summary>Returns the number of live (non-tombstoned) keys in this leaf.</summary>
    Task<int> CountAsync();

    /// <summary>
    /// Returns, in one grain turn, the number of live keys in this leaf (as
    /// <see cref="CountAsync()"/> counts them) and the highest of those keys, or
    /// <see langword="null"/> when the leaf holds none. A shard's bulk append
    /// reads it from the rightmost leaf: the count sizes the fill of that leaf,
    /// and the key is the shard's right edge, at or below which every entry of a
    /// re-driven append has already been grafted (issue #5460).
    /// </summary>
    Task<(int LiveCount, string? HighestLiveKey)> GetAppendTailAsync();

    /// <summary>
    /// Returns the number of live (non-tombstoned) keys in this leaf whose key
    /// falls in the half-open range [<paramref name="startInclusive"/>,
    /// <paramref name="endExclusive"/>). A <see langword="null"/> bound is
    /// unbounded on that side; <c>CountAsync(null, null)</c> is equivalent to
    /// <see cref="CountAsync()"/>. Bounds use the same Ordinal comparison and
    /// in-progress-split-boundary handling as <see cref="GetKeysAsync"/>, so a
    /// ranged count matches an equivalent ranged key enumeration exactly while
    /// shipping only an integer (no keys cross the wire).
    /// </summary>
    Task<int> CountAsync(string? startInclusive, string? endExclusive);

    /// <summary>
    /// Counts live keys in the range and reads the leaf bounds and successor
    /// after the count in the same turn, without a second metadata round trip.
    /// </summary>
    Task<LeafCountPage> CountAndNextSiblingAsync(string? startInclusive, string? endExclusive);

    /// <summary>
    /// Reads live keys in the range and then the leaf bounds and successor in
    /// the same turn, preserving the read gates of <see cref="GetKeysAsync"/>.
    /// </summary>
    Task<(List<string> Keys, LeafChainLink Link)> GetKeysAndNextSiblingAsync(string? startInclusive, string? endExclusive);

    /// <summary>
    /// Returns a point-in-time count of live and tombstoned-or-expired entries
    /// in this leaf in a single call. Used by the diagnostics aggregation path
    /// (<see cref="ILattice.DiagnoseAsync"/>) to compute tombstone ratios without
    /// a second grain round-trip. Expired entries count toward
    /// <see cref="LeafStats.Tombstones"/> because they are reaped by the same
    /// compaction pass.
    /// </summary>
    Task<LeafStats> GetStatsAsync();

    /// <summary>
    /// Reads statistics and then the leaf bounds and successor in the same turn,
    /// preserving the replay and pending-transaction gates of <see cref="GetStatsAsync"/>.
    /// </summary>
    Task<LeafStatsPage> GetStatsAndNextSiblingAsync();

    /// <summary>Returns the grain identity of the right sibling leaf, or <c>null</c>.</summary>
    Task<GrainId?> GetNextSiblingAsync();

    /// <summary>Sets the right sibling pointer (called during splits).</summary>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> (issue #4919,
    /// the sibling-pointer counterpart of #4914): a split calls a sibling setter on
    /// a neighbouring leaf while holding its own <c>_splitGate</c>. Queuing behind a
    /// neighbour turn suspended on the shard root - whose link can split the parent
    /// internal node and re-parent the caller, which then waits on the caller's gate -
    /// formed a cross-grain cycle that only the grain call timeout broke. The body is
    /// serialised by the per-activation <c>_splitGate</c>, and the state write by the
    /// leaf's persist-write gate.
    /// </remarks>
    [AlwaysInterleave]
    Task SetNextSiblingAsync(GrainId? siblingId);

    /// <summary>Returns the grain identity of the left sibling leaf, or <c>null</c>.</summary>
    Task<GrainId?> GetPrevSiblingAsync();

    /// <summary>Sets the left sibling pointer (called during splits).</summary>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> for the same
    /// reason as <see cref="SetNextSiblingAsync"/> (issue #4919): a splitting leaf
    /// repoints its right neighbour's back-link while holding its own
    /// <c>_splitGate</c>, so the call must not queue behind that neighbour's turn.
    /// </remarks>
    [AlwaysInterleave]
    Task SetPrevSiblingAsync(GrainId? siblingId);

    /// <summary>
    /// Returns, in one round trip, everything the shard root needs to decide
    /// whether this leaf may be folded out of the leaf chain: its live row
    /// count, its chain linkage, its owned key range, and whether it carries
    /// state that forbids reclaim however empty it looks.
    /// <para>
    /// A reclaim pass walks the whole chain, so gathering these as separate
    /// accessor calls would multiply the walk by the number of accessors.
    /// </para>
    /// </summary>
    Task<LeafReclaimProbe> GetReclaimProbeAsync();

    /// <summary>
    /// Atomically points this leaf past <paramref name="expectedNext"/> and
    /// widens its owned range to cover what that successor gave up, and
    /// returns whether it did - and when it did not, which of the four
    /// declinations fired.
    /// <para>
    /// The compare half is what makes empty-leaf reclaim safe against a
    /// concurrent split. Reclaim is a multi-grain sequence while the split
    /// gate is per-grain, so a split of this leaf can land between a caller
    /// reading the sibling pointer and writing it; that split inserts a new
    /// leaf between this one and the successor being removed, and a blind
    /// write would point past it, orphaning a leaf holding the rows the split
    /// had just moved into it. When <see cref="GetNextSiblingAsync"/> would no
    /// longer return <paramref name="expectedNext"/>, this declines and
    /// changes nothing.
    /// </para>
    /// <para>
    /// The unlink and the widen share one persist deliberately. Performed as
    /// two writes there is a window in which this leaf has taken over routing
    /// for the vacated range while still declaring the narrower span the WAL
    /// materialiser filters by, so a write landing in that window survives in
    /// cache and vanishes on the next projection rebuild. The widen is
    /// monotonic, so a re-driven reclaim converges.
    /// </para>
    /// <para>
    /// The result is a <see cref="LeafUnlinkOutcome"/> rather than a
    /// <see langword="bool"/> because four unrelated conditions decline this
    /// call and a caller that cannot tell them apart reports every one as the
    /// first one. That is not a cosmetic loss - see
    /// <see cref="LeafUnlinkOutcome"/> for the production misdiagnosis it
    /// produced. Every declination still leaves this leaf exactly as it was
    /// found, so the outcome is for the log, never for control flow beyond
    /// "did it happen".
    /// </para>
    /// </summary>
    Task<LeafUnlinkOutcome> TryUnlinkSuccessorAsync(
        GrainId expectedNext,
        GrainId? newNext,
        string? absorbHighKeyExclusive);

    /// <summary>
    /// Clears the durable completion marker for a successor reclaim after its
    /// routing, back-link and grain-state cleanup have completed.
    /// </summary>
    Task CompletePendingReclaimAsync(GrainId retiredLeafId);

    /// <summary>
    /// Extends this leaf's exclusive high bound to cover the range vacated by
    /// a successor that is being reclaimed from the chain, passing
    /// <see langword="null"/> when that successor was the chain tail.
    /// <para>
    /// The operation widens only and never narrows, which makes it idempotent:
    /// a reclaim re-driven after a crash converges rather than walking the
    /// bound back over a range this leaf has since been given. It is the
    /// counterpart of the donor's bound narrowing in
    /// <see cref="Grains.BPlusLeafGrain"/>'s split completion.
    /// </para>
    /// <para>
    /// It runs AFTER the successor leaves the routing table, not before. The
    /// two orderings trade different risks and reclaim takes this one
    /// deliberately: widening first would have two leaves declaring the same
    /// span at once, and the WAL materialiser filters by exactly that span, so
    /// one record would materialise into both. Retiring routing first instead
    /// leaves the span owned by nobody for the length of the fold, which loses
    /// nothing as long as it is closed - so a caller that retires routing and
    /// then fails to widen must compensate before it returns rather than
    /// leaving the gap for a later pass, and
    /// <see cref="IShardRootGrain.ReclaimEmptyLeavesAsync"/> does exactly that.
    /// </para>
    /// </summary>
    Task AbsorbSuccessorRangeAsync(string? highKeyExclusive);

    /// <summary>
    /// Latches this leaf as retired, but only if it is still empty at the
    /// moment of the call, and returns whether it did.
    /// <para>
    /// This is the decision point of empty-leaf chain reclaim, and it is
    /// conditional because the decision to fold a leaf away is taken on the
    /// evidence of a <see cref="GetReclaimProbeAsync"/> several grain calls
    /// earlier. The leaf mutation surface is <c>[AlwaysInterleave]</c>, so a
    /// write can be routed, logged, applied and acknowledged inside that
    /// window; folding unconditionally would erase it, and because the key
    /// then routes to a predecessor whose projection checkpoint is already
    /// past that offset, it would never re-materialise. Re-checking here, and
    /// refusing every mutation from here on, is what makes the fold safe.
    /// </para>
    /// <para>
    /// It latches rather than clears so that the caller can take the decision
    /// BEFORE it makes any destructive change, not after. Once this returns
    /// <see langword="true"/> the leaf's contents can no longer change, so the
    /// caller may unlink it and hand its range on knowing the state it
    /// measured is the state it will destroy. Clearing is a separate, later
    /// step (<see cref="ClearGrainStateAsync"/>), by which point the leaf is
    /// unreachable by routing and by the chain alike.
    /// </para>
    /// <para>
    /// Returns <see langword="false"/> when the leaf has acquired rows or
    /// reclaim-blocking state, or when a mutation raced the decision. The
    /// caller abandons the fold and leaves the leaf routed and intact, which
    /// is an ordinary outcome rather than a failure.
    /// </para>
    /// <para>
    /// The retirement latch is durable. The predecessor records the
    /// completion obligation in the same persist as the unlink, so a process
    /// crash cannot reopen a leaf that is still routed or strand an untracked
    /// removed leaf.
    /// </para>
    /// </summary>
    Task<bool> TryBeginRetirementAsync();

    /// <summary>
    /// Reopens a leaf that <see cref="TryBeginRetirementAsync"/> latched when
    /// the compare-and-swap explicitly declined before committing the unlink.
    /// </summary>
    Task AbandonRetirementAsync();

    /// <summary>
    /// Latches this leaf closed so an operator-invoked orphan repair can
    /// unsplice it, and returns whether the latch was taken. Reopened by
    /// <see cref="AbandonRetirementAsync"/>, exactly like
    /// <see cref="TryBeginRetirementAsync"/>.
    /// <para>
    /// This is the same latch <see cref="TryBeginRetirementAsync"/> takes,
    /// under a <b>different safety argument</b>, and the difference is the
    /// only reason it is a separate method.
    /// <see cref="TryBeginRetirementAsync"/> derives its safety from the leaf
    /// being empty - what it measures is what gets destroyed - and refuses
    /// anything holding a row. An orphaned leaf is characteristically not
    /// empty, because rows materialise at activation by WAL replay through a
    /// predicate keyed on the leaf's shard and declared bounds and never on
    /// its identity, so an orphan sharing bounds with a live leaf materialises
    /// a full shadow copy of that leaf's range. The emptiness gate therefore
    /// refuses precisely the leaves that need retiring, which is why the
    /// empty-leaf reclaim pass has never been able to dispose of one
    /// (issue 3269).
    /// </para>
    /// <para>
    /// <b>The replacement argument is the caller's to make, and this method
    /// cannot check it.</b> A leaf sees only itself, and unreachability is a
    /// property of the tree. Before calling this, the shard root must have
    /// proven that no descent from the root reaches this leaf, and that every
    /// key this leaf holds is readable from the descent-reachable leaf that
    /// owns it. The first makes the row set frozen - no write can be routed
    /// here - and the second makes clearing the leaf lossless. Calling this
    /// without both proofs destroys data.
    /// </para>
    /// <para>
    /// What it does still check: no mutation in flight, and no split, seal or
    /// prepared-transaction state that could resurrect rows after the
    /// caller's proof was taken. A mutation in flight is reported as a
    /// refusal rather than waited out, because on a leaf no descent reaches it
    /// is evidence the unreachability finding is wrong.
    /// </para>
    /// </summary>
    Task<bool> TryBeginOrphanRetirementAsync();

    /// <summary>
    /// Associates this leaf with a tree, enabling named options resolution.
    /// Called once by the shard root after creating the grain. Idempotent.
    /// </summary>
    Task SetTreeIdAsync(string treeId);

    /// <summary>
    /// Binds the tree and owning shard in one dispatch. Preserves the ordered,
    /// idempotent writes and birth pin of the individual setters.
    /// </summary>
    Task SetBindingAsync(string treeId, int shardIndex);

    /// <summary>Returns the tree ID this leaf is associated with, or <c>null</c> if not yet set.</summary>
    Task<string?> GetTreeIdAsync();

    /// <summary>
    /// Drives this leaf's WAL replay forward and reports, per leaf, whether the
    /// persisted checkpoint actually advanced (issue #2692 Half B). Called by the
    /// WAL GC blocked-leaf sweep against the leaf whose unusable durable
    /// materialiser pin is blocking its tree's cursor floor.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>Why this exists rather than a read-only touch.</b> The per-partition
    /// checkpoint advance is reached from exactly one call site in the whole
    /// solution, inside <c>OnActivateAsync</c>. For a leaf that is <i>already
    /// active</i> that site is not merely unlikely to run, it is unreachable, so
    /// a resident leaf never replays, its checkpoint stays at the sentinel, its
    /// Zero block pin is permanent, and its tree cannot trim. The sweep's
    /// previous touch was a read-only <see cref="GetTreeIdAsync"/> chosen because
    /// "the work is done by activation, not by the call" - correct for a dormant
    /// leaf and precisely the defect for a live one, which returns promptly and
    /// replays nothing.
    /// </para>
    /// <para>
    /// <b>Why replaying a live leaf is safe.</b> The checkpoint is a <i>read</i>
    /// position, not an applied position - the highest offset this leaf has
    /// scanned, inclusive. Re-applying an entry is idempotent under the CRDT and
    /// HLC merge, and the per-leaf range and shard filter drops entries this leaf
    /// does not own while still moving the read position forward. So a drive on a
    /// live leaf performs exactly the act the claim describes.
    /// </para>
    /// <para>
    /// <b>Why it is <see cref="AlwaysInterleaveAttribute"/>.</b> A drive replays
    /// the readable WAL window and can run for a long time. Left on the ordinary
    /// turn-based path it would block every foreground read and write on the leaf
    /// for its duration, converting a retention defect into a latency outage. The
    /// leaf bounds itself to one concurrent drive per activation instead, and
    /// reports <see cref="LeafStarvationDriveOutcome.AlreadyDriving"/> rather than
    /// stacking a second whole-window replay on the same leaf.
    /// </para>
    /// <para>
    /// Failure propagates to the caller as an ordinary faulted call, which is the
    /// reason the drive lives on a grain method and not in the activation hook:
    /// Orleans does not run <c>OnDeactivateAsync</c> when <c>OnActivateAsync</c>
    /// throws, so a failure there may not legally propagate.
    /// </para>
    /// <para>
    /// <b>A refusal is not a failure of the leaf.</b> Drives never queue for a
    /// replay permit, so a drive that finds the per-silo GC share of the replay
    /// gate full is refused before it replays anything (issue #3480), and
    /// returns <see cref="LeafStarvationDriveOutcome.AdmissionRefused"/> rather
    /// than raising a <see cref="LatticeSaturatedException"/> (issue #3761); the
    /// refusal is counted on <see cref="LatticeMetrics.SaturationRefusals"/> with
    /// source <see cref="LatticeSaturationSource.ReplayPermitAdmission"/>. A
    /// silo running an earlier build still raises the exception, so callers
    /// keep honouring both.
    /// A call through this method is admitted as the WAL GC sweep's, which the
    /// leaf's own coverage-lag timer drives cannot crowd out of the share
    /// (issue #3575).
    /// </para>
    /// </remarks>
    [AlwaysInterleave]
    Task<LeafStarvationDriveOutcome> DriveStarvedCheckpointAsync();

    /// <summary>
    /// Banks this leaf's durable materialiser pin without replaying anything
    /// (issue #3599): commits any pending checkpoint advance, captures a
    /// snapshot when a partition's checkpoint has run ahead of its durable
    /// coverage and the existing no-loss precondition holds, and publishes the
    /// pin at <c>min(persisted checkpoint, durable snapshot coverage)</c> per
    /// partition. Called by the WAL GC blocked-leaf sweep as the first tier for
    /// a floor-holding leaf, before it spends a replay permit on
    /// <see cref="DriveStarvedCheckpointAsync"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <b>It acquires no replay permit.</b> A leaf whose pin froze below its
    /// persisted checkpoint - because nothing republished it after a capture
    /// restamped coverage, or because its last debounced pin mirror never
    /// landed - is owed only the drive's tail, not its replay. Spending a replay
    /// permit on such a leaf starves the leaves that genuinely need one.
    /// </para>
    /// <para>
    /// <b>It never loosens the pin.</b> The published offset stays clamped by
    /// durable snapshot coverage read after the capture's outcome, so a capture
    /// that is declined, fails, or is not attempted still publishes
    /// <c>min(persisted, existing coverage)</c>. The pin store merges by
    /// monotonic maximum, so a redundant call is a no-op.
    /// </para>
    /// <para>
    /// An ordinary turn-based call rather than
    /// <see cref="AlwaysInterleaveAttribute"/>: it is short, it mutates
    /// persisted state, and it does no replay whose duration would warrant
    /// interleaving foreground traffic. It does not wait for the activation
    /// replay: while one is outstanding, or while a starvation drive or warm
    /// rescue is in flight on the activation, it returns without work, since
    /// the replay owns the checkpoint until it latches and the other two end in
    /// the same publish. The caller grades success by re-reading the durable
    /// pin, not by a return value, and escalates when it did not move.
    /// </para>
    /// </remarks>
    Task BankDurablePinAsync();

    /// <summary>
    /// Retires the durable record that a division to <paramref name="siblingId"/>
    /// is not yet known to the shard root (issue #4795). Called by the shard
    /// root once the link intent for that sibling is durable. A call naming any
    /// other sibling, or arriving when no record is held, is a no-op. A call
    /// arriving while a split holds the leaf's split gate returns at once and is
    /// applied on its own turn once the gate is free (issue #6570); the record
    /// is kept while the sibling's split hand-off marker cannot be closed.
    /// </summary>
    /// <param name="siblingId">The sibling whose link intent is now durable.</param>
    Task AcknowledgeSplitLinkRecordedAsync(GrainId siblingId);

    /// <summary>
    /// Completes one division of this leaf that its shard root has taken and is
    /// now driving (issue #5847; see
    /// <see cref="IShardRootGrain.RequestLeafDivisionAsync"/>). Resumes an
    /// interrupted division, hands back one completed but not yet linked, or
    /// divides the leaf when it is over capacity, and returns the
    /// <see cref="SplitResult"/> for the shard root to link, exactly as a write
    /// returns one. Returns <see langword="null"/> when there is nothing to do or
    /// the division declined to start; in the second case the leaf keeps the
    /// request and re-requests it after a back-off.
    /// </summary>
    /// <remarks>
    /// <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/>, like the rest of
    /// the leaf mutation surface: the division waits for the commits admitted
    /// before it, including the write that requested it, and must not queue
    /// behind them.
    /// </remarks>
    [AlwaysInterleave]
    Task<SplitResult?> CompleteRequestedDivisionAsync();

    /// <summary>
    /// Stores a grain reference to the parent internal node so this leaf
    /// can propagate its <see cref="ChildDigestSnapshot"/> upward when
    /// its projection digest changes. Called once by the shard root
    /// after creating the grain (next to <see cref="SetTreeIdAsync"/>);
    /// also re-called when a split rotates the leaf beneath a new
    /// parent. A <see langword="null"/> parent marks this leaf as the
    /// shard root itself (the flat-tree case where the root is a leaf),
    /// so digest propagation stops at the leaf and the shard reads the
    /// leaf's digest directly. Idempotent: a re-call with the same id
    /// is a no-op; a re-call with a different id overwrites the slot
    /// and triggers a fresh full-fold republish so the new parent
    /// converges with the leaf's current digest.
    /// </summary>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> (issue #4914,
    /// the leaf counterpart of #3523): a leaf's capture turn links its own split
    /// through the shard root, and when that link overflows the parent internal
    /// node, the parent's split re-parents the moved children - this leaf among
    /// them - from inside the root's link frame. Queuing behind the capture turn
    /// that is waiting on the root formed a turn-level cycle that only the grain
    /// call timeout broke. The body is serialised by the per-activation
    /// <c>_splitGate</c>, and the state write by the leaf's persist-write gate.
    /// </remarks>
    [AlwaysInterleave]
    Task SetParentAsync(GrainId? parentId);

    /// <summary>
    /// Persists the parent binding, then reads the child's digest in one dispatch.
    /// Retains the replay barrier and split/persist gates of <see cref="SetParentAsync"/>,
    /// without publishing back into the parent that is awaiting this seed.
    /// </summary>
    /// <remarks>Must interleave for the same split-link cycle as <see cref="SetParentAsync"/>.</remarks>
    [AlwaysInterleave]
    Task<ChildDigestSnapshot> SetParentAndGetChildDigestSnapshotAsync(GrainId? parentId);

    /// <summary>
    /// Returns this leaf's current contribution to its parent internal
    /// node's subtree fold: the raw 16-byte
    /// <c>ProjectionHash</c>, the total entry count (live plus
    /// tombstoned), and the persisted projection-checkpoint offset.
    /// Distinct from <see cref="GetProjectionDigestAsync"/>, which folds
    /// these three fields into a single XxHash128 fingerprint for
    /// public consumption. Used by the parent's lazy-backfill path when
    /// no prior snapshot has been recorded for this leaf (e.g. a
    /// freshly-activated internal node observing legacy state, or a
    /// crash-recovery rebuild).
    /// </summary>
    /// <remarks>
    /// Marked <see cref="Orleans.Concurrency.AlwaysInterleaveAttribute"/> (issue #4914):
    /// a synchronous read pulled by a parent internal node from inside its gated
    /// seeding frame, directly after <see cref="SetParentAsync"/>, so it must not
    /// queue behind a turn on this leaf that waits on that frame.
    /// </remarks>
    [AlwaysInterleave]
    Task<ChildDigestSnapshot> GetChildDigestSnapshotAsync();

    /// <summary>
    /// Returns a leaf-only <see cref="ShardTopologyNode"/> describing this
    /// leaf's key range, live/tombstone split, and entry count. Called by
    /// the shard root only when the shard's root node is itself a leaf
    /// (a flat tree); for taller trees a leaf is summarised from its
    /// parent's stored snapshot table without a call back into the leaf.
    /// </summary>
    Task<ShardTopologyNode> GetTopologyNodeAsync();

    /// <summary>
    /// Persists the [<paramref name="lowKeyInclusive"/>,
    /// <paramref name="highKeyExclusive"/>) ownership range for this
    /// leaf. Called exactly once at sibling-birth time by
    /// <c>CompleteSplitAsync</c> on the donor leaf - the donor stamps
    /// the split key as the sibling's low and the donor's pre-split
    /// high as the sibling's high. Idempotent: subsequent calls are
    /// no-ops once <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.LowKeyInclusive"/>
    /// has been seeded. The persisted bounds are consulted at
    /// activation time by the WAL materialiser to filter out records
    /// whose key falls outside this leaf's range (intra-shard
    /// sibling-leaf fanout regression). A <see langword="null"/>
    /// bound means "no constraint on that side" - used both for the
    /// chain's leftmost leaf (low = null) and the chain's rightmost
    /// leaf (high = null), and for legacy state shapes that
    /// pre-date this slot.
    /// </summary>
    Task SetKeyRangeAsync(string? lowKeyInclusive, string? highKeyExclusive);

    /// <summary>
    /// Narrows this leaf's exclusive high bound to <paramref name="highKeyExclusive"/>
    /// when the current bound is open or lies above it, and links
    /// <paramref name="nextSibling"/> as its successor, both in one persist; a call
    /// that changes neither persists nothing, so a re-driven caller converges. A
    /// shard's bulk append calls it on the rightmost leaf before it links the
    /// leaves it appended, so the leaf stops declaring the keyspace those leaves
    /// now own: the WAL materialiser replays into a leaf every record its declared
    /// range covers, so a leaf left open-ended would re-materialise every later key
    /// of its shard when it next activated (issue #5460). Linking in the same
    /// persist means a write for a key at or above the bound forwards to the
    /// successor from the moment the bound narrows, rather than failing open onto
    /// this leaf outside its span (issue #5654). Throws
    /// <see cref="InvalidOperationException"/> when the bound is at or below the
    /// leaf's low bound.
    /// <para>
    /// Returns, in <see cref="LeafNarrowResult.Rows"/>, a copy of every row at or above
    /// the bound, tombstones included, with its stamp and metadata, and removes nothing
    /// (issue #5610). The graft
    /// relocates them into the appended leaves and then calls
    /// <see cref="DropRelocatedRowsAsync"/>, so a relocation that fails part-way is
    /// handed the same rows again when the graft is re-driven. A converged leaf
    /// returns an empty list.
    /// </para>
    /// <para>
    /// Returns <see langword="null"/>, having changed nothing, when the leaf would
    /// narrow but writes it admitted earlier were still unapplied at its drain
    /// deadline (issue #5706): narrowing then could leave such a write's record
    /// unapplied by every leaf. The caller links without narrowing, as 10.2.0 does.
    /// </para>
    /// <para>
    /// A leaf that has divided is no longer the last one, and linking
    /// <paramref name="nextSibling"/> behind it would drop its new half from the chain
    /// (issue #7090). When the first of <paramref name="relocationTargets"/> sets
    /// <see cref="GraftEntry.AttachOnlyAtEnd"/>, such a leaf changes nothing and names the
    /// new half in <see cref="LeafNarrowResult.Successor"/>. It decides while it holds its
    /// division gate, so no division can come in between. Asked this way it never returns
    /// <see langword="null"/>: at a missed drain deadline it narrows and hands its rows back all the
    /// same, but reports no <see cref="LeafNarrowResult.ReadFrontier"/> (issue #7149). A write that
    /// ends later is stored on the leaf that has its key by then.
    /// </para>
    /// <para>
    /// The result also carries the leaf's replay frontier when this call narrowed it
    /// (<see cref="LeafNarrowResult.ReadFrontier"/>, issue #5752): the appended leaves
    /// may start reading the WAL no higher than it, or a record of their range that
    /// another author appended and this leaf never applied would be applied by no leaf.
    /// </para>
    /// <para>
    /// Before handing the rows back, the leaf moves the saga shadow markers and the
    /// isolation of its prepared buckets that cover them to the appended leaf in
    /// <paramref name="relocationTargets"/> that will receive each row (issue #5755),
    /// as a split and a span forward do, so no destination holds a relocated row
    /// without its read gate.
    /// </para>
    /// </summary>
    /// <param name="highKeyExclusive">The new exclusive high bound. Must not be <see langword="null"/>.</param>
    /// <param name="nextSibling">The successor to link with the narrowed bound, or <see langword="null"/> to leave the successor unchanged.</param>
    /// <param name="relocationTargets">
    /// The appended leaves in ascending separator order, the first at
    /// <paramref name="highKeyExclusive"/>; a row is relocated to the last one whose
    /// separator is at or below its key. <see langword="null"/> to move no marker.
    /// </param>
    Task<LeafNarrowResult?> NarrowHighKeyAsync(
        string highKeyExclusive,
        GrainId? nextSibling = null,
        List<GraftEntry>? relocationTargets = null);

    /// <summary>
    /// Returns, in one turn, a copy of every row this leaf holds, tombstones included,
    /// and its replay frontier read before the copy (issue #5766). A shard's bulk load
    /// calls it on each leaf of the root it replaced: it merges the rows into the
    /// loaded tree and caps the loaded leaves' read position at the lowest frontier,
    /// so a record of their range that another author appended and this leaf never
    /// applied is replayed by the loaded leaf that owns it. Changes nothing.
    /// </summary>
    Task<LeafNarrowResult> CopyRowsForBulkLoadAsync();

    /// <summary>
    /// Drops the rows a bulk-append graft has relocated out of this leaf (issue
    /// #5610): each named key whose row this leaf no longer declares and still
    /// holds at exactly the stamp given. A row rewritten since, or one inside the
    /// leaf's declared range, is kept. The drop is persisted before this returns,
    /// and undone if the persist fails. Idempotent.
    /// </summary>
    /// <param name="relocated">The relocated keys and the stamps they were handed back with. Must not be <see langword="null"/>.</param>
    Task DropRelocatedRowsAsync(Dictionary<string, HybridLogicalClock> relocated);
    /// <summary>
    /// Returns this leaf's persisted owned-key-range bounds
    /// (<see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.LowKeyInclusive"/> /
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.HighKeyExclusive"/>) as a
    /// <see cref="LeafKeyRange"/> together with what <see cref="GetNextSiblingAsync"/>
    /// returns, read in one grain turn, so a bounded leaf-chain walk that needs
    /// both to advance pays one call per leaf. The shard-root coordinator consults
    /// the bounds to terminate a paged range-scan sibling walk as soon as it
    /// provably leaves the requested range, instead of reading every remaining
    /// leaf to the end of the tree. A cheap in-memory read of persisted topology
    /// state - it does not scan the leaf's entries or wait for a WAL replay.
    /// </summary>
    Task<LeafChainLink> GetKeyRangeAndNextSiblingAsync();

    /// <summary>
    /// Returns this leaf's persisted owned-key-range bounds together with what
    /// <see cref="GetPrevSiblingAsync"/> returns, read in one grain turn, so a
    /// reverse leaf-chain walk that needs both to advance pays one call per leaf.
    /// Like <see cref="GetKeyRangeAndNextSiblingAsync"/>, it answers from
    /// persisted topology state and does not wait for a WAL replay.
    /// </summary>
    /// <remarks>
    /// Interleaves (issue #7084): a leaf that a division has made asks the leaf before it, which
    /// may be waiting for the new one in the turn that divides it.
    /// </remarks>
    [AlwaysInterleave]
    Task<LeafPrevChainLink> GetKeyRangeAndPrevSiblingAsync();

    /// <summary>
    /// Seeds every birth-time metadata slot on a freshly created split
    /// sibling in a single round-trip: tree id, shard index, ownership
    /// key range, and the next/prev sibling pointers. Replaces the five
    /// separate gated setter RPCs (<see cref="SetTreeIdAsync"/>,
    /// <c>SetShardIndexAsync</c>, <see cref="SetKeyRangeAsync"/>,
    /// <see cref="SetNextSiblingAsync"/>, <see cref="SetPrevSiblingAsync"/>)
    /// the donor used to issue serially, each behind its own gate acquire
    /// and its own <c>WriteStateAsync</c>. Carries the same idempotent
    /// semantics as the individual setters - the write-once slots
    /// (tree id, shard index, key-range low bound) are skipped when
    /// already seeded - but acquires the per-activation split gate once
    /// and persists once for the whole batch, collapsing the split
    /// fast-path's sibling-seeding cost from five cross-grain
    /// persist round-trips to one.
    /// </summary>
    Task InitializeSiblingAsync(SiblingInitialization init);

    /// <summary>
    /// Applies a batch of per-partition projection-checkpoint hints in a
    /// single round-trip, stamping initial checkpoint offsets on a freshly
    /// created leaf so its first activation can skip replaying WAL entries
    /// that were already materialised into its <c>Entries</c> at birth.
    /// Called by <c>CompleteSplitAsync</c> on the donor leaf with the
    /// shard's per-partition WAL head offsets captured at split time, after
    /// the donor has populated the sibling's entries via
    /// <see cref="MergeEntriesAsync"/>.
    /// <para>
    /// <paramref name="offsetsByPartition"/> index <c>p</c> is the WAL head
    /// offset to hint for partition <c>p</c>; a non-positive entry is
    /// skipped. Each partition's hint is applied under that partition's
    /// <c>LatticeApplyOffsetContext</c> scope, opened <em>inside</em> this
    /// method, so the sibling's clamp targets the correct offset space.
    /// </para>
    /// <para>
    /// <b>The partition must travel in the argument, which is why there is no
    /// singular form.</b> A prior <c>SetCheckpointOffsetHintAsync(long)</c>
    /// took only an offset and resolved its partition from
    /// <c>LatticeApplyOffsetContext.CurrentPartition ?? 0</c>. That context is
    /// an <c>AsyncLocal</c>, and an <c>AsyncLocal</c> does not flow across an
    /// Orleans grain call, so over a grain reference the scope was always
    /// absent at the callee and every hint landed on partition 0 whatever the
    /// caller meant - silently, with no error, under a name that reads as
    /// partition-agnostic. It was removed rather than documented (issue #2699).
    /// To hint a single partition <c>p</c>, pass an array whose only positive
    /// entry is at index <c>p</c>.
    /// </para>
    /// <para>
    /// Routes through <c>ILeafProjection.SetCheckpointOffsetAsync</c> so the
    /// existing unresolved-prepare clamp is honoured; for a sibling at birth
    /// there are no unresolved prepares so the clamp is a no-op. Idempotent:
    /// a hint that is not strictly ahead of this leaf's current checkpoint for
    /// its partition is <em>ignored by this callee</em>, so a re-call with a
    /// smaller offset is a no-op.
    /// </para>
    /// <para>
    /// <b>The callee performs that drop; the projection seam does not.</b>
    /// <c>ILeafProjection.SetCheckpointOffsetAsync</c> <em>enforces</em>
    /// monotonic non-decrease by <em>rejecting</em> a backward move with an
    /// <see cref="ArgumentOutOfRangeException"/>, not by absorbing it - and
    /// that rejection is load-bearing for its non-hint callers, so it is not
    /// softened. A caller must not assume a stale hint is harmless because
    /// "the seam enforces non-decrease": it is harmless only because this
    /// method drops it first (issue #3360).
    /// </para>
    /// <para>
    /// A hint is also dropped for a partition a starvation drive on this
    /// activation has latched as stale: that partition's WAL was trimmed past
    /// an offset its persisted checkpoint still needs, so the range up to the
    /// hint was never applied here, and stamping it would persist a checkpoint
    /// past rows the leaf does not hold (issue #3477). The drop is logged once
    /// per latch as a warning.
    /// </para>
    /// </summary>
    /// <param name="offsetsByPartition">Per-partition WAL head offsets, indexed by partition ordinal. Must not be <see langword="null"/>.</param>
    Task SetCheckpointOffsetHintsAsync(long[] offsetsByPartition);

    /// <summary>
    /// Records that ownership of the given <paramref name="sortedMovedSlots"/>
    /// has migrated away from this leaf's owning shard. Subsequent read
    /// entrypoints on this leaf (<see cref="GetAsync"/>,
    /// <see cref="GetWithVersionAsync"/>, <see cref="ExistsAsync"/>,
    /// <see cref="GetManyAsync"/>) return null/false for any key whose
    /// <c>ShardMap.GetVirtualSlot(key, virtualShardCount)</c> falls in
    /// the moved-slot set, sealing the persistent-orphan read path that
    /// the cache-coherence prune pass cannot reach via the
    /// <see cref="Orleans.Lattice.BPlusTree.ILeafCacheGrain"/> pending-key delegation hole.
    /// <para>
    /// The implementation does NOT touch <c>Entries</c>
    /// - storage stays inconsistent on the source for moved slots so
    /// the k-way merge ordering invariant in <c>LatticeGrain.KeysAsync</c>
    /// remains intact. Physically removing the entries would re-shape
    /// the leaf chain mid-scan and break the ordering guarantee that
    /// the merge relies on; sealing the read path at the leaf preserves
    /// the invariant and is provably unobservable through any reader
    /// because the cache prunes on the next
    /// <see cref="GetDeltaSinceAsync"/>.
    /// </para>
    /// <para>
    /// Idempotent on identical input. Persists the moved-slot set,
    /// bumps the version vector + revision cookie, and persists once.
    /// </para>
    /// </summary>
    /// <param name="sortedMovedSlots">Sorted, distinct virtual-slot indices that have moved away.</param>
    /// <param name="virtualShardCount">The virtual shard count in force at the moment of the move.</param>
    Task MarkSlotsMovedAwayAsync(int[] sortedMovedSlots, int virtualShardCount);

    /// <summary>
    /// Lifts the moved-away seal recorded by
    /// <see cref="MarkSlotsMovedAwayAsync"/> for
    /// <paramref name="sortedSlots"/>, so reads on those slots are served from
    /// this leaf again.
    /// <para>
    /// Called on every leaf of the <b>survivor</b> shard when an online
    /// consolidation folds virtual slots back onto a shard that had previously
    /// split them away. The seal is otherwise sticky by design; consolidation
    /// is the one operation that legitimately reverses it, and it does so only
    /// after the donor has been frozen and its entries drained onto this
    /// shard, so nothing stale is ever unsealed.
    /// </para>
    /// <para>
    /// The lift also records a fresh delivery sequence for every key this leaf
    /// holds in a reclaimed slot, so a <c>LeafCacheGrain</c> that pruned those
    /// rows while the slot was sealed is shipped them again on its next refresh
    /// instead of answering a miss for a key this leaf owns.
    /// </para>
    /// <para>
    /// Idempotent and allocation-lean: a leaf carrying no seal, or none for
    /// the requested slots, returns without touching storage. Slots recorded
    /// under a different virtual shard count are left untouched.
    /// </para>
    /// </summary>
    /// <param name="sortedSlots">Sorted, distinct virtual slots to unseal.</param>
    /// <param name="virtualShardCount">Virtual shard count the slots are expressed in.</param>
    Task UnmarkSlotsMovedAwayAsync(int[] sortedSlots, int virtualShardCount);

    /// <summary>
    /// Returns a <see cref="StateDelta"/> containing all entries whose timestamp is
    /// newer than what <paramref name="sinceVersion"/> has seen.
    /// Returns an empty delta if the caller is already up to date.
    /// All callers pass an empty version. Another one can pass over an atomic batch's write that ended since: it has the stamp of its prepare, or a change one just above that.
    /// </summary>
    Task<StateDelta> GetDeltaSinceAsync(VersionVector sinceVersion);

    /// <summary>
    /// Returns what <see cref="GetDeltaSinceAsync"/> returns together with what
    /// <see cref="GetNextSiblingAsync"/> returns, read in one grain turn after the
    /// delta, so a leaf-chain walk that needs both pays one call per leaf instead
    /// of two.
    /// </summary>
    Task<LeafDeltaPage> GetDeltaSinceAndNextSiblingAsync(VersionVector sinceVersion);

    /// <summary>
    /// Captures pending keys before the cursor delta in one leaf turn, so a
    /// cache refresh cannot pair a post-terminal pending set with pre-terminal rows.
    /// <para>
    /// <c>PendingKeys</c> is the set of keys that currently have a pending-tx
    /// mutation on this leaf (the saga has prepared a write but the registry has
    /// not yet recorded a terminal decision, OR the terminal has been recorded but
    /// the leaf has not yet drained the pending bucket), empty when the leaf has no
    /// pending-tx activity. <see cref="Orleans.Lattice.BPlusTree.ILeafCacheGrain"/>
    /// uses it to identify keys whose cached value may differ from the strict
    /// atomic-visibility outcome; those reads bypass the cache and dial back to the
    /// primary leaf.
    /// </para>
    /// <para>
    /// <c>Delta</c> holds every entry the caller has not yet observed, addressed by
    /// an activation-scoped <see cref="LeafDeliveryCursor"/> rather than the LWW
    /// <see cref="VersionVector"/>, so cross-cluster applies whose source HLC is
    /// below the destination leaf's published clock are still delivered. If
    /// <paramref name="sinceCursor"/>'s <see cref="LeafDeliveryCursor.Epoch"/> does
    /// not match the leaf activation's epoch (<see cref="LeafDeliveryCursor.Empty"/>
    /// from a fresh cache, or a stale cursor from a previous activation), the delta
    /// is a full snapshot of every live entry; otherwise it carries only entries
    /// whose sequence is strictly greater than <paramref name="sinceCursor"/>'s
    /// <see cref="LeafDeliveryCursor.Sequence"/>. Either way
    /// <see cref="StateDelta.DeliveryCursor"/> is the leaf's current cursor.
    /// </para>
    /// </summary>
    Task<(List<string> PendingKeys, StateDelta Delta)> GetCacheRefreshAsync(LeafDeliveryCursor sinceCursor);

    /// <summary>
    /// Returns a snapshot of every prepared mutation currently buffered
    /// in this leaf's pending-tx map whose key hashes into one of the
    /// virtual slots in <paramref name="sortedMovedSlots"/>. Used by the
    /// retroactive shadow-forward sweep at the entry of a shard
    /// split's <c>BeginShadowWrite</c> phase so prepares that landed on
    /// the source shard <em>before</em> the split's shadow-forward
    /// window opened are replayed into the destination shard's pending
    /// bucket.
    /// <para>
    /// <paramref name="sortedMovedSlots"/> must be ascending; lookup
    /// uses <c>Array.BinarySearch</c>. The
    /// <paramref name="virtualShardCount"/> is the
    /// <see cref="Orleans.Lattice.ShardMap.VirtualShardCount"/>-equivalent
    /// constant from the active <see cref="ShardMap"/> - the same value
    /// every saga-coordinator + shard-split slot calculation already
    /// uses. Returns an empty list when no pending bucket exists, no
    /// pending key falls into a migrating slot, or the moved-slot
    /// array is empty (steady-state hot path).
    /// </para>
    /// <para>
    /// The returned <see cref="Orleans.Lattice.BPlusTree.PendingMutationSnapshot"/> carries the
    /// authoring <c>(Timestamp, OriginClusterId, VectorClock)</c> tuple
    /// verbatim so the retroactive shadow-forward sweep can re-stamp each replay through
    /// <see cref="LatticeHlcOverrideContext"/> +
    /// <see cref="LatticeOriginContext"/> +
    /// <see cref="LatticeVectorClockContext"/> scopes; the destination
    /// leaf's pending-tx bucket then carries the same identity as the
    /// source leaf's, and the saga's terminal mark drains both via the
    /// same LWW path. Lightweight: returns the in-memory snapshot
    /// without touching persistent state.
    /// </para>
    /// </summary>
    Task<List<PendingMutationSnapshot>> GetPendingMutationsForSlotsAsync(int[] sortedMovedSlots, int virtualShardCount);

    /// <summary>
    /// <see cref="GetPendingMutationsForSlotsAsync"/> followed by
    /// <see cref="GetNextSiblingAsync"/> in one grain turn, so a leaf-chain walk
    /// that reads both pays one call per leaf instead of two.
    /// </summary>
    Task<LeafPendingMutationsPage> GetPendingMutationsForSlotsAndNextSiblingAsync(int[] sortedMovedSlots, int virtualShardCount);

    /// <summary>
    /// What a leaf asks that still has the prepares of open batches for keys a division has moved here: whether a delete has removed
    /// what they did. Of a change that is so if the key is deleted here and the batch is over for it, of a value if the delete is as new as its
    /// prepare or newer (issue #7131).
    /// </summary>
    /// <param name="batches">The batches.</param>
    /// <param name="keys">The key of each.</param>
    /// <param name="valuesPreparedAt">The stamp of each prepared value, or <see langword="null"/> for a change of a counter, set or map.</param>
    Task<List<bool>> AreRemovedByDeletesAsync(List<Guid> batches, List<string> keys, List<HybridLogicalClock?> valuesPreparedAt);

    /// <summary>
    /// Drops every in-memory pending mutation of each id in
    /// <paramref name="transactionIds"/> on this leaf, without recording a
    /// transaction-registry decision and without surfacing prepared values, then
    /// returns what <see cref="GetNextSiblingAsync"/> returns, in one grain turn.
    /// Used by receiver re-seed settlement, after the drain, to clear the buckets
    /// of a poisoned saga the export showed decided at, or gone from, the origin,
    /// and by a saga discarding its prepares on a copy it left. A leaf-chain
    /// discard walk pays one call per leaf, and the leaf persists its durable
    /// discard markers at most once.
    /// </summary>
    Task<GrainId?> DiscardPendingTransactionsAndGetNextSiblingAsync(Guid[] transactionIds);

    /// <summary>
    /// Every key this leaf holds a prepare for under
    /// <paramref name="transactionId"/> (issue #4522), including keys a leaf
    /// split left stranded here, mapped to its original prepare stamp when the
    /// prepare is a marked last-writer-wins prepare, or to <see langword="null"/>
    /// when it is not (an unmarked or CRDT-delta prepare, whose stamp is not one
    /// a terminal may apply at). <see langword="null"/> when the leaf holds no
    /// prepare for the saga. The buckets and their marks are replayed from the
    /// write-ahead log, so the answer survives a reactivation. Read by the saga
    /// coordinator after a prepare, so its committed-values backstop can be
    /// applied at each key's own stamp.
    /// </summary>
    /// <param name="transactionId">The saga whose prepares to read.</param>
    Task<Dictionary<string, HybridLogicalClock?>?> GetOriginalPrepareStampsAsync(Guid transactionId);

    /// <summary>
    /// An atomic-write saga's prepared batch write (issue #6900): writes
    /// <paramref name="entries"/> exactly as <see cref="SetManyStampedAsync"/> does -
    /// or as <see cref="SetManyAsync"/> does when <paramref name="routing"/> forces an
    /// unstamped append - and reports each entry's original prepare stamp from the
    /// bucket it landed in, as <see cref="GetOriginalPrepareStampsAsync"/> would, so the
    /// saga need not read the stamps back in a separate round.
    /// <see cref="PreparedSetManyResult.Stamps"/> is <see langword="null"/> unless this
    /// leaf bucketed every entry under the ambient saga.
    /// </summary>
    /// <param name="entries">The saga's prepared entries routed to this leaf.</param>
    /// <param name="routing">The shard-level routing the write is admitted under.</param>
    [AlwaysInterleave]
    Task<PreparedSetManyResult> SetManyPreparedAsync(List<KeyValuePair<string, byte[]>> entries, Grains.WalRoutingStamp routing);

    /// <summary>
    /// Returns a <see cref="StateDelta"/> containing only the entries whose
    /// virtual slot is in <paramref name="sortedMovedSlots"/> and whose
    /// timestamp is newer than what <paramref name="sinceVersion"/> has seen,
    /// followed by the leaf's chain link (as
    /// <see cref="GetKeyRangeAndNextSiblingAsync"/> returns it) in one grain turn.
    /// Used by the adaptive split and online consolidation coordinators to drain
    /// only moved-slot data from each leaf, eliminating the cost of serialising
    /// entries the coordinator would otherwise discard, at one call per leaf. The
    /// slot list must be sorted in ascending order; lookup uses binary search.
    /// The link is read after the replay barrier the delta awaits, so it is
    /// consistent with the delta it accompanies.
    /// </summary>
    Task<LeafDeltaPage> GetDeltaSinceForSlotsAndNextSiblingAsync(VersionVector sinceVersion, int[] sortedMovedSlots, int virtualShardCount);

    /// <summary>
    /// Bulk-merges entries (including tombstones) into this leaf using LWW semantics,
    /// preserving original timestamps. Used during splits to transfer entries without
    /// re-stamping them. Idempotent - re-merging the same entries is a no-op.
    /// <para>
    /// The batch is marked <see cref="ImmutableAttribute"/> so that a same-silo
    /// call hands the caller's dictionary and payload arrays straight through
    /// instead of deep-copying every value. Without the marker Orleans clones
    /// each <c>byte[]</c> on a co-located call, so a bounded batch sized to fit
    /// a memory budget transiently occupies twice that budget - the copy is
    /// unconditional on the same-silo path and every caller of this method is
    /// co-located in a single-silo deployment.
    /// </para>
    /// <para>
    /// THE INVARIANT THIS BUYS THE PERFORMANCE WITH: a caller must not mutate
    /// the dictionary, or any payload array in it, after handing it over. The
    /// callee retains the payload references in its cache, so a post-call write
    /// by the caller would be observable as silent corruption of committed leaf
    /// state rather than as a failure. This is the same bargain <c>WalRecord</c>
    /// already makes: its payload crosses to the WAL grain uncopied for exactly
    /// this reason, and the arrays it shares are the very ones passed to this
    /// method. All callers are internal
    /// (<c>EnsureInternalOrigin</c> forbids an external origin), so the
    /// invariant is checkable by inspection rather than hoped for.
    /// </para>
    /// </summary>
    Task MergeEntriesAsync([Immutable] Dictionary<string, LwwValue<byte[]>> entries);

    /// <summary>
    /// <see cref="MergeEntriesAsync"/> appended under the shard root's routing,
    /// <paramref name="routing"/>, as the leaf's own write (#6166): a routed record is
    /// attributed to this leaf, where an unrouted one raises the partition's unstamped
    /// watermark and holds every leaf whose range it falls in. A stale generation fails
    /// before anything is applied, so the caller retries under the current one. The same
    /// caller contract as <see cref="MergeEntriesAsync"/> applies to <paramref name="entries"/>.
    /// </summary>
    /// <param name="entries">The rows to merge.</param>
    /// <param name="routing">The shard root's admission routing.</param>
    Task MergeEntriesStampedAsync([Immutable] Dictionary<string, LwwValue<byte[]>> entries, Grains.WalRoutingStamp routing);

    /// <summary>
    /// Seeds <paramref name="entries"/> into a leaf a bulk operation has created and not
    /// yet published (#5812): <see cref="MergeEntriesAsync"/>, except that the appends
    /// claim no append epoch for this activation. Under an open bulk switch they carry
    /// the bulk-seed stamp class with the shard root's routing generation,
    /// <paramref name="seedRouting"/>, captured after the switch's marker opened; with
    /// no switch they are appended unstamped and reported. The leaf's first epoch claim
    /// at a partition is therefore made by its first live write, once it is reachable.
    /// The same caller contract as <see cref="MergeEntriesAsync"/> applies to
    /// <paramref name="entries"/>.
    /// </summary>
    /// <param name="entries">The seeded rows.</param>
    /// <param name="seedRouting">The shard root's routing for a switched seed, or <see cref="Grains.WalRoutingStamp.Unstamped"/>.</param>
    Task MergeBulkSeedAsync([Immutable] Dictionary<string, LwwValue<byte[]>> entries, Grains.WalRoutingStamp seedRouting);

    /// <summary>
    /// Returns the sorted list of live (non-tombstoned) keys in this leaf
    /// that fall within the optional [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) range.
    /// If <paramref name="afterExclusive"/> is provided, only keys strictly greater than
    /// that value are returned. If <paramref name="beforeExclusive"/> is provided, only keys
    /// strictly less than that value are returned. These parameters support continuation-token
    /// pagination to avoid transferring keys that will be discarded by the caller.
    /// </summary>
    Task<List<string>> GetKeysAsync(string? startInclusive = null, string? endExclusive = null, string? afterExclusive = null, string? beforeExclusive = null, Orleans.Lattice.LatticePredicateNode? predicate = null);

    /// <summary>
    /// Returns the sorted list of live (non-tombstoned) key-value pairs in this leaf
    /// that fall within the optional [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>) range.
    /// If <paramref name="afterExclusive"/> is provided, only entries with keys strictly
    /// greater than that value are returned. If <paramref name="beforeExclusive"/> is provided,
    /// only entries with keys strictly less than that value are returned. These parameters
    /// support continuation-token pagination to avoid transferring values that will be
    /// discarded by the caller.
    /// </summary>
    Task<List<KeyValuePair<string, byte[]>>> GetEntriesAsync(string? startInclusive = null, string? endExclusive = null, string? afterExclusive = null, string? beforeExclusive = null, Orleans.Lattice.LatticePredicateNode? predicate = null);

    /// <summary>
    /// Removes tombstones whose wall-clock age exceeds <paramref name="gracePeriod"/>,
    /// along with live entries whose TTL expired that long ago. Tracks a
    /// <c>LastCompactionVersion</c> to skip redundant scans when no writes have
    /// occurred since the last compaction.
    /// <para>
    /// <b>The call is bounded and may return with work outstanding.</b> It
    /// spends a wall-clock budget and yields when that budget is spent, so one
    /// call returns comfortably inside the Orleans request timeout however many
    /// tombstones the leaf holds - the overrun issue 4135 reports. The caller
    /// must therefore read
    /// <see cref="Orleans.Lattice.BPlusTree.LeafCompactionResult.Completed"/>
    /// and keep the leaf nominated for a later pass when it is
    /// <see langword="false"/>; treating every successful return as a drained
    /// leaf would drop it from the shard-root dirty set with condemned entries
    /// still in place.
    /// </para>
    /// <para>
    /// Truncation loses no work. Each reaped entry is committed to the WAL
    /// before it leaves the cache, so a later pass re-scans but finds strictly
    /// less, and the leaf drains across however many passes it takes.
    /// </para>
    /// </summary>
    Task<LeafCompactionResult> CompactTombstonesAsync(TimeSpan gracePeriod);

    /// <summary>
    /// <see cref="CompactTombstonesAsync"/> under a reap ceiling (issue #4615):
    /// a tombstone, or a TTL-expired live entry, is reaped only when it is past
    /// <paramref name="gracePeriod"/> and stamped strictly below
    /// <paramref name="reapCeiling"/>. A replicated tree's ceiling is the point
    /// below which no write the entry beats can still be delivered here, so a
    /// reap never lets a late older write resurrect the key. An entry the
    /// ceiling keeps is treated as still inside the grace window.
    /// </summary>
    Task<LeafCompactionResult> CompactTombstonesBelowAsync(TimeSpan gracePeriod, HybridLogicalClock reapCeiling);

    /// <summary>
    /// <see cref="CompactTombstonesAsync"/> (or, when <paramref name="reapCeiling"/>
    /// is set, <see cref="CompactTombstonesBelowAsync"/>) followed by the leaf's
    /// chain link in one grain turn, so the compaction coordinator's chain walk
    /// pays one call per leaf instead of two. Compaction never changes the leaf's
    /// sibling pointer or bounds; the link is read after it completes.
    /// </summary>
    Task<LeafCompactionPage> CompactTombstonesAndNextSiblingAsync(TimeSpan gracePeriod, HybridLogicalClock? reapCeiling);

    /// <summary>
    /// Returns all live (non-tombstoned) key-value pairs in this leaf.
    /// Used by the tree resize operation to drain entries before purging.
    /// </summary>
    Task<Dictionary<string, byte[]>> GetLiveEntriesAsync();

    /// <summary>
    /// Returns all live (non-tombstoned, non-expired) entries in this leaf as
    /// raw <see cref="LwwEntry"/> records, preserving both the source
    /// <see cref="Orleans.Lattice.HybridLogicalClock"/> version and the absolute
    /// <c>ExpiresAtTicks</c> (TTL), followed by what
    /// <see cref="GetNextSiblingAsync"/> returns, in one grain turn, so a
    /// leaf-chain walk that reads both pays one call per leaf. Used by snapshot /
    /// restore paths that must not lose TTL metadata when transferring entries
    /// between shards or trees. Not a read-path API: public read contracts
    /// continue to filter expired entries via <see cref="GetLiveEntriesAsync"/>.
    /// </summary>
    Task<LeafLiveRawEntriesPage> GetLiveRawEntriesAndNextSiblingAsync();

    /// <summary>
    /// Captures the replication delta followed by the live-entry page used at
    /// bootstrap open, preserving both reads' visibility rules in one call.
    /// </summary>
    Task<(StateDelta Delta, LeafLiveRawEntriesPage Live)> GetBootstrapCaptureAsync(VersionVector sinceVersion);

    /// <summary>
    /// Reads live entries and pending prepares for a bootstrap reconcile scan,
    /// with the next-sibling pointer sampled after both payload reads.
    /// </summary>
    Task<(List<LwwEntry> Entries, LeafPendingMutationsPage Pending)> GetLiveRawEntriesAndPendingAsync(
        int[] sortedSlots, int virtualShardCount);

    /// <summary>
    /// Merges entries into this leaf using LWW semantics, preserving original
    /// timestamps. Unlike <see cref="MergeEntriesAsync"/>, this method checks
    /// for leaf overflow and triggers a split if needed.
    /// Returns a <see cref="SplitResult"/> if the leaf split, otherwise <c>null</c>.
    /// <para>
    /// When <paramref name="isCrossShardMigration"/> is <c>true</c>, the
    /// merge runs the asymmetric migration-vs-foreground rule: an incoming
    /// entry is dropped if the destination already holds a non-migration
    /// entry for the same key, and otherwise the stored entry is stamped
    /// with <c>IsMigrated = true</c>. The flag is intended for the
    /// cross-shard migration callsites only (the source-shard drain in
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.TreeShardSplitGrain"/>
    /// and the per-write shadow-forward in
    /// <c>ShardRootGrain.Split.cs</c>). All other callers (cross-cluster
    /// replication, tree-merge, snapshot restore, intra-shard
    /// sibling-merge) MUST pass <c>false</c> so the merge runs the
    /// symmetric LWW-by-HLC contract and the incoming entry's own
    /// <c>IsMigrated</c> flag is preserved verbatim.
    /// </para>
    /// <para>
    /// The batch is marked <see cref="ImmutableAttribute"/>, so a same-silo call shares it
    /// instead of copying every value: a bulk append fills a leaf through this method, up to a
    /// whole leaf's bytes at once (issue #7090). As for <see cref="MergeEntriesAsync"/>, a caller
    /// must not change the dictionary or a payload array in it after the call, and the leaf
    /// changes neither.
    /// </para>
    /// </summary>
    Task<SplitResult?> MergeManyAsync([Immutable] Dictionary<string, LwwValue<byte[]>> entries, bool isCrossShardMigration = false);

    /// <summary>
    /// Applies a batch of typed CRDT deltas in one grain call, collapsing the
    /// per-key WAL round-trip into a single batched commit-log dispatch. The
    /// batched counterpart of
    /// <see cref="ApplyCrdtDeltaAsync(string, LatticeMergeMode, byte[])"/>, and the
    /// CRDT counterpart of <see cref="SetManyAsync"/>.
    /// <para>
    /// <b>Not atomic.</b> A partial failure leaves the batch half-applied. Every
    /// entry folds a CRDT delta, so a retried batch converges rather than
    /// clobbering.
    /// </para>
    /// </summary>
    /// <param name="deltas">The key / typed-delta-bytes pairs to apply.</param>
    /// <param name="mode">
    /// The CRDT merge mode for the whole batch. A tree resolves exactly one CRDT
    /// shape, so the mode is per batch rather than per entry.
    /// </param>
    Task<SplitResult?> ApplyCrdtDeltaManyAsync(List<KeyValuePair<string, byte[]>> deltas, LatticeMergeMode mode);

    /// <summary>
    /// Clears all persistent state for this grain - its own leaf row, and the
    /// separate snapshot manifest and segment rows keyed by its identity - and
    /// deactivates it. Used by every path that permanently removes a leaf: tree
    /// purge, shard retirement, empty-leaf reclaim and orphan repair.
    /// <para>
    /// Idempotent and resumable: a throw means the clear is still owed, and
    /// calling it again on a leaf whose own row is already gone finishes the
    /// snapshot clear (issue #4383).
    /// </para>
    /// <para>
    /// Once the leaf's row is deleted, the activation never writes it back: a
    /// checkpoint advance still pending is discarded rather than flushed on
    /// deactivation, and any later write on that activation fails (issue #4419).
    /// </para>
    /// </summary>
    Task ClearGrainStateAsync();

    /// <summary>
    /// <see cref="ClearGrainStateAsync"/> for a purge of a deleted tree (issue
    /// #4700). Before anything is cleared it marks the leaf's row record as cleared
    /// by a purge, durably, and it keeps the record afterwards, so a recovery of
    /// the tree can tell this deliberate clear apart from a lost row and re-create
    /// the leaf empty. Idempotent and resumable, like the plain clear.
    /// </summary>
    Task ClearGrainStateForPurgeAsync();

    /// <summary>
    /// Captures the right sibling before clearing this leaf, then returns it
    /// only after the clear succeeds. Uses the purge recovery mark when
    /// <paramref name="forPurge"/> is true; otherwise performs a plain clear.
    /// </summary>
    Task<GrainId?> ClearGrainStateAndGetNextSiblingAsync(bool forPurge);

    /// <summary>
    /// Re-asserts this leaf's binding to <paramref name="treeId"/> and
    /// <paramref name="shardIndex"/> on recovery of a deleted tree (issue #4700).
    /// A leaf with a state row is bound as by the birth seams. A leaf with no state
    /// row is re-created empty only when its row record shows a purge cleared it:
    /// the purge's leftover snapshot and witness are deleted first, and the mark is
    /// reset once the new row is durable. Any other rowless leaf - one whose row may
    /// have been lost - is refused with <c>LeafStateRowLostException</c>. A fault
    /// reading the record propagates, so the recovery fails and can be retried.
    /// </summary>
    /// <param name="treeId">The physical tree the leaf belongs to.</param>
    /// <param name="shardIndex">The shard the leaf belongs to.</param>
    Task RecoverBindingAsync(string treeId, int shardIndex);

    /// <summary>
    /// Returns a deterministic XxHash128 <see cref="LeafProjectionDigest"/>
    /// of this leaf's materialised projection. Two leaves that have
    /// applied the same prefix of the same per-shard WAL produce
    /// byte-identical digests; used by chaos tests and operator tooling
    /// to detect cross-silo divergence the moment the WAL becomes the
    /// rebuild source of truth.
    /// </summary>
    Task<LeafProjectionDigest> GetProjectionDigestAsync();

    /// <summary>
    /// Returns this leaf's contribution to its parent's subtree fold
    /// restricted to the entries whose key falls in the half-open range
    /// [<paramref name="startInclusive"/>, <paramref name="endExclusive"/>):
    /// the raw 16-byte XOR-fold projection hash over only the in-range
    /// entries, the in-range entry count (live plus tombstoned), and the
    /// leaf's persisted projection-checkpoint offset. A <see langword="null"/>
    /// bound denotes negative infinity (<paramref name="startInclusive"/>)
    /// or positive infinity (<paramref name="endExclusive"/>); passing both
    /// as <see langword="null"/> folds the entire leaf (the whole-leaf raw
    /// snapshot: raw XOR hash, total entry count, checkpoint offset). The
    /// per-entry contribution is byte-identical to the
    /// whole-leaf fold, so a separator-key boundary that straddles this leaf
    /// still yields a content-convergent partial digest independent of each
    /// cluster's physical B+ tree layout. Used by the shard-root range-fold
    /// (<see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetShardProjectionDigestForRangeAsync"/>)
    /// that backs the cross-cluster anti-entropy Merkle walk. Strictly
    /// read-only: never mutates data or any cursor.
    /// </summary>
    /// <param name="startInclusive">Inclusive lower key bound, or <see langword="null"/> for unbounded below.</param>
    /// <param name="endExclusive">Exclusive upper key bound, or <see langword="null"/> for unbounded above.</param>
    Task<ChildDigestSnapshot> GetProjectionDigestForRangeAsync(string? startInclusive, string? endExclusive);

    /// <summary>
    /// Returns the persisted projection-checkpoint offset for this leaf together
    /// with its chain link (as <see cref="GetKeyRangeAndNextSiblingAsync"/>
    /// returns it) in one metadata read. The checkpoint is the highest WAL offset
    /// this leaf's activation-time replay has SCANNED, which includes entries it
    /// skipped as another leaf's work rather than applied through
    /// <c>ILeafProjection.Apply</c> (issue #2270). See
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.ProjectionCheckpointOffset"/>.
    /// Read-only diagnostic accessor used by the operator-facing
    /// materialiser-lag surface (<c>ILattice.GetMaterialiserLagAsync</c>)
    /// to compute the shard-wide <c>WAL_head - min(leaf.checkpoint)</c>
    /// back-pressure metric without forcing a checkpoint flush. Read the
    /// resulting lag as "WAL this leaf has not yet read", not "work this
    /// leaf still owes": an idle leaf that owns none of the traffic keeps
    /// pace with the head while applying nothing. Does not wait for replay.
    /// </summary>
    Task<LeafCheckpointPage> GetProjectionCheckpointAndNextSiblingAsync();

    /// <summary>
    /// Operator-facing projection rebuild seam. Captures the leaf bounds and
    /// successor (as <see cref="GetKeyRangeAndNextSiblingAsync"/> returns them),
    /// then resets this leaf's
    /// materialised projection (<c>Entries</c>,
    /// the incremental <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.ProjectionHash"/>,
    /// the persisted <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.ProjectionCheckpointOffset"/>,
    /// and the per-leaf saga pending-tx map) to its post-activation
    /// zero state, persists the cleared projection slots in a single
    /// <c>WriteStateAsync</c> call, and
    /// deactivates the grain so the next activation re-materialises the
    /// projection through the existing activation-time path: it reloads
    /// the leaf's snapshot where a usable one exists (the rebuild does not
    /// clear it) and replays the per-shard WAL after it, from the start of
    /// the readable WAL only for a partition no snapshot covers. Topology-bearing slots
    /// (<see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.TreeId"/>,
    /// <see cref="Orleans.Lattice.BPlusTree.State.LeafNodeState.ShardIndex"/>, sibling pointers,
    /// key-range bounds, split markers, parent pointer) are preserved
    /// verbatim so the rebuild observes the same WAL-filter context the
    /// pre-rebuild leaf used. Used after a corrupt-projection incident, where
    /// it re-derives only the part no snapshot covers, or to bring back a
    /// leaf refused with <see cref="LeafProjectionStaleException"/> once the
    /// loss of the trimmed range is accepted; an over-budget replay against
    /// <see cref="LatticeOptions.MaxLeafReplayEntries"/> is advisory and needs
    /// no rebuild.
    /// <para>
    /// A snapshot that is present but proven unreadable - an unreadable row
    /// payload, or a missing or unreadable segment - is cleared first, accepting
    /// the loss of whatever only it held, so the next activation does not fail
    /// its replay closed on it again (issue #4450). A readable or absent
    /// snapshot is left alone, and a snapshot load that throws fails the
    /// rebuild rather than discarding a snapshot that may merely have been
    /// unreachable.
    /// </para>
    /// <para>
    /// Asynchronous failure mode: a transient storage failure on the
    /// persist surfaces back to the caller with the durable row still in
    /// its pre-rebuild shape. This activation, whose in-memory projection is
    /// already cleared, is deactivated all the same, so the leaf comes back
    /// from the stored row and serves as before. The call should be retried.
    /// </para>
    /// <para>
    /// The captured link is returned without reactivating the leaf the rebuild
    /// deactivates. The rebuild retires rather than awaits the replay barrier.
    /// </para>
    /// </summary>
    Task<LeafChainLink> RebuildProjectionAndNextSiblingAsync();

    /// <summary>
    /// Applies the saga terminal mark for <paramref name="transactionId"/>
    /// against this leaf's pending-transaction map. When
    /// <paramref name="committed"/> is <c>true</c> every prepared mutation
    /// recorded under the transaction is flipped into the visible
    /// projection via LWW merge; when <c>false</c> every prepared mutation
    /// is dropped. Idempotent - replaying the same terminal mark for a
    /// leaf that holds no pending bucket under <paramref name="transactionId"/>
    /// is a no-op (the dedup guarantee survives until activation
    /// recycling, after which the WAL replay reseeds it).
    /// <para>
    /// Called by the saga coordinator's terminal-broadcast loop via
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.AppendTxTerminalAsync"/>; not intended
    /// for direct user invocation.
    /// </para>
    /// <para>
    /// <b>Cross-migration LWW backstop.</b> When the optional
    /// <paramref name="committedValues"/> dictionary is supplied (only on the
    /// commit path), it carries the saga's committed (key, value) pairs that
    /// route to this leaf <em>at terminal-broadcast time</em>. The leaf
    /// applies the values as a LWW-safe backstop only when it holds no
    /// pending bucket for <paramref name="transactionId"/> - i.e. when the
    /// prepare-phase shadow-forward into this leaf was dropped by a mid-saga
    /// shard-split / drain race. In every other case the existing
    /// pending-flip path is the authoritative source and the backstop is a
    /// no-op. The backstop stamp is <see cref="Orleans.Lattice.HybridLogicalClock.Tick"/>
    /// of the leaf's current clock, guaranteeing strict-greater HLC ordering
    /// against any stale pre-saga value already in
    /// <c>Entries</c>. The backstop persists via
    /// <c>WriteStateAsync</c> so a subsequent
    /// reactivation observes the post-saga projection even though the
    /// WAL on this leaf contains no prepare for this saga.
    /// </para>
    /// </summary>
    /// <param name="transactionId">The saga's transaction id stamped on every prepared mutation. Must not be <see cref="Guid.Empty"/>; the call is a no-op for that value.</param>
    /// <param name="committed"><c>true</c> to flip pending mutations into the visible projection; <c>false</c> to drop them.</param>
    /// <param name="committedValues">
    /// Optional cross-migration LWW backstop. When non-null and
    /// <paramref name="committed"/> is <c>true</c>, the leaf applies each
    /// <c>(key, value)</c> as a LWW-safe write only when it holds no
    /// pending bucket under <paramref name="transactionId"/>. The shard root
    /// groups the dictionary per leaf by descent; a key the leaf's declared
    /// span excludes (a descent that predates a split) is re-delivered to the
    /// neighbouring leaf on the key's side rather than stored here, as is a
    /// prepared key a split moved away from this leaf. Passing <c>null</c> is the
    /// pre-backstop call shape and remains supported for wire compatibility.
    /// </param>
    Task ApplyTxTerminalAsync(
        Guid transactionId,
        bool committed,
        IReadOnlyDictionary<string, byte[]>? committedValues = null);

    /// <summary>
    /// Durably carries already-decided replay prepares to their current leaf
    /// owner and commits them with replay stamping. Preserves tombstones,
    /// expiry, original prepare stamps, batch membership and typed CRDT deltas.
    /// </summary>
    /// <remarks>
    /// <c>remainingForwards</c> is for leaves of v10.6.0 and earlier, which hand the batch from neighbour to neighbour and stop
    /// after so many. A leaf of this version finds the owner first and needs no limit (issue #7177), so it always sends the default.
    /// </remarks>
    Task ApplyPreparedReplayCommitAsync(
        Guid transactionId,
        List<PendingMutationSnapshot> preparedMutations,
        HybridLogicalClock terminalTimestamp,
        int remainingForwards = 64);

    /// <summary>
    /// Carries out the batch <paramref name="transactionId"/> on this leaf if the leaf holds prepares of it and
    /// the registry reports it as committed, and hands the values of keys that a division has moved on to their leaves
    /// (issue #7128). Does nothing otherwise. A leaf to the right asks for it when it has refused reads for such
    /// a value for a while. The batch's own end may come before, at the same time or later.
    /// </summary>
    /// <returns>The leaf to the left, or <see langword="null"/> for the first one.</returns>
    Task<GrainId?> CarryOutCommittedBatchAsync(Guid transactionId);

    /// <summary>
    /// Returns the leaf's current
    /// <see cref="Orleans.Lattice.HybridLogicalClock"/>. Used by
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.AppendTxTerminalAsync"/> to compute a
    /// terminal-mark HLC strictly greater than every prepare's stamp in
    /// the saga, so cross-cluster receivers - which merge inbound
    /// records by HLC across WAL partitions - observe the saga's
    /// prepared writes <em>before</em> the terminal mark and never
    /// flush an empty pending bucket on a too-early terminal arrival.
    /// <para>
    /// Read-only accessor: does not advance the leaf's clock and does
    /// not touch persistent state. Cheap on the steady-state hot path
    /// (a single in-memory field read).
    /// </para>
    /// </summary>
    Task<HybridLogicalClock> GetClockAsync();

    /// <summary>
    /// <see cref="GetClockAsync"/> followed by the leaf's right-sibling pointer and
    /// bounds in one grain turn, so the shard root's bounded range-clock probe pays
    /// one call per leaf instead of two. Read-only, like <see cref="GetClockAsync"/>.
    /// </summary>
    Task<LeafClockPage> GetClockAndNextSiblingAsync();

    /// <summary>
    /// Installs a per-saga shadow marker on this destination leaf
    /// claiming that the source-side saga <paramref name="transactionId"/>
    /// affected each key in <paramref name="keys"/>. The marker is
    /// consulted by the read path whenever an
    /// <see cref="Orleans.Lattice.Primitives.LwwValue{T}.IsMigrated"/>=<c>true</c> entry is about
    /// to be surfaced for one of those keys: an in-flight or aborted
    /// saga lets the migrated pre-saga value pass through (strict
    /// isolation), while a saga that has committed at the registry
    /// but whose backstop terminal has not yet reached this leaf
    /// triggers a <see cref="StaleShardRoutingException"/> so the
    /// <c>LatticeGrain</c> deadline-bounded retry loop re-fans once
    /// the backstop arrives.
    /// <para>
    /// Installed by the split coordinator
    /// (<see cref="Orleans.Lattice.BPlusTree.ITreeShardSplitGrain"/>) during the drain and
    /// retroactive-sweep phases of an online shard split, naming
    /// every in-flight saga whose prepared mutations touched keys
    /// migrating into the destination shard. The marker is cleared
    /// automatically by <see cref="ApplyTxTerminalAsync"/> when the
    /// saga's terminal reaches this leaf - so the marker has at most
    /// saga-lifetime memory footprint and degenerates to a no-op
    /// outside of an active split.
    /// </para>
    /// <para>
    /// Idempotent on identical input; an empty <paramref name="keys"/>
    /// list is a no-op (the saga touched only non-moved slots on
    /// source). <paramref name="transactionId"/> must be non-empty -
    /// the matching terminal mark needs a non-default key to clear
    /// the marker.
    /// </para>
    /// </summary>
    /// <param name="transactionId">
    /// The source-side saga identifier whose prepared mutations
    /// affected the listed keys. Must not be <see cref="Guid.Empty"/>.
    /// </param>
    /// <param name="keys">
    /// The keys this saga affected on source whose virtual slots are
    /// migrating to the destination shard owning this leaf. Must not
    /// be <c>null</c>.
    /// </param>
    Task MarkSagaShadowAsync(Guid transactionId, IReadOnlyList<string> keys);

    /// <summary>
    /// Captures a point-in-time snapshot of this leaf's per-activation
    /// entry cache and persists it into the dedicated
    /// <see cref="Grains.ILeafSnapshotStorageGrain"/> keyed by this
    /// leaf's grain id. The captured snapshot carries the leaf's
    /// already-persisted <c>ProjectionCheckpointOffset</c> as its
    /// <c>SnapshotOffset</c>; subsequent activations that find a
    /// snapshot whose offset exceeds the persisted checkpoint may
    /// rehydrate the cache from the snapshot instead of replaying
    /// the WAL from the checkpoint forward.
    /// <para>
    /// Driven by the leaf itself: the activation hook captures once
    /// after tail replay when the fall-off-log detector raises the
    /// <see cref="Orleans.Lattice.BPlusTree.Grains.FallOffLogDecision.SnapshotPending"/> advisory,
    /// and every <see cref="LatticeOptions.LeafSnapshotReClassifyEveryNCheckpoints"/>
    /// successful checkpoint persist re-classifies and (on advisory)
    /// re-captures. The call is a no-op when the leaf has not yet
    /// applied any WAL entry (the persisted checkpoint is the
    /// "nothing applied" sentinel <c>-1</c>) or when the leaf has no
    /// resolved tree id (uninitialised activation). The snapshot grain
    /// holds at most one blob per leaf; a successful capture overwrites
    /// any previous snapshot.
    /// </para>
    /// </summary>
    Task CaptureSnapshotAsync();

    /// <summary>
    /// First pass of the per-shard snapshot-baseline capture: freezes this
    /// leaf's committed projection cache, its per-partition projection frontier
    /// (the offsets the cache already reflects), and its in-flight prepared
    /// sagas into a serializable <see cref="LeafBaselineFreeze"/>, and returns it
    /// with the leaf's right-sibling pointer in one grain turn, so the freeze
    /// pass pays one call per leaf. Read-only - no leaf state is mutated, so the
    /// pointer is the one a separate read would have returned. The shard root
    /// captures every leaf's freeze, then reads a uniform per-partition
    /// <c>capturedHead</c> <b>after</b> all freezes have returned so that
    /// <c>frontier_p &lt;= capturedHead_p</c> for every leaf and partition with
    /// no overshoot, and finally calls <see cref="FoldTailOntoFrozenAsync"/> on
    /// each leaf with that head.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token observed during the freeze.</param>
    Task<LeafBaselineFreezePage> FreezeProjectionAndNextSiblingAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Second pass of the per-shard snapshot-baseline capture: re-seeds a
    /// transient fold from <paramref name="freeze"/> (committed rows plus
    /// prepared sagas) and replays only this leaf's own
    /// <c>(frontier_p, capturedHead_p]</c> WAL tail on top of it, returning the
    /// materialised committed rows. Each WAL record is applied exactly once
    /// relative to the frozen cache, so non-idempotent CRDT folds are never
    /// double-counted; leaves own disjoint key ranges, so no record is
    /// double-applied across the chain. Read-only - no leaf state is mutated.
    /// </summary>
    /// <param name="freeze">This leaf's frozen projection from <see cref="FreezeProjectionAndNextSiblingAsync"/>.</param>
    /// <param name="capturedHead">
    /// The uniform per-partition WAL head the shard captured after every leaf
    /// froze. Indexed by WAL partition number; the fold reads
    /// <c>(freeze.FrontierPerPartition[p], capturedHead[p] - 1]</c> per
    /// partition. Must not be <c>null</c>.
    /// </param>
    /// <param name="cancellationToken">Cancellation token observed during the fold.</param>
    Task<IReadOnlyList<LeafSnapshotRow>> FoldTailOntoFrozenAsync(
        LeafBaselineFreeze freeze,
        long[] capturedHead,
        CancellationToken cancellationToken);

    /// <summary>
    /// <see cref="FoldTailOntoFrozenAsync"/> for a snapshot capture that holds a
    /// saga decision gate (issue #4485). After the tail fold, every prepared
    /// bucket still pending at <paramref name="capturedHead"/> is resolved
    /// against the gate's decision snapshot (D0), exactly as a live multi-key
    /// read resolves it: a saga Committed in D0 reads post-saga, an
    /// Indeterminate one reads absent, and any other reads pre-saga. Every shard
    /// of the capture resolves against the same D0, so no saga is split across
    /// the capture. Throws <see cref="TxDecisionGateRefusedException"/> when the
    /// gate is no longer held.
    /// </summary>
    /// <param name="freeze">This leaf's frozen projection from <see cref="FreezeProjectionAndNextSiblingAsync"/>.</param>
    /// <param name="capturedHead">The uniform per-partition WAL head the shard captured.</param>
    /// <param name="decisionGate">The capture's decision gate.</param>
    /// <param name="cancellationToken">Cancellation token observed during the fold.</param>
    Task<IReadOnlyList<LeafSnapshotRow>> FoldTailOntoFrozenGatedAsync(
        LeafBaselineFreeze freeze,
        long[] capturedHead,
        SnapshotDecisionGate decisionGate,
        CancellationToken cancellationToken);

    /// <summary>
    /// Test-only seam: requests that the grain runtime collect this
    /// activation by calling <c>DeactivateOnIdle</c> from inside the
    /// grain. Integration tests use this to exercise activation-time
    /// snapshot rehydration end-to-end: capture a snapshot, force the
    /// activation to deactivate, then re-acquire the grain and observe
    /// that the rehydrate path restored the cache without replaying
    /// the full WAL. Production callers must not invoke this; the
    /// silo's idle-collection scheduler is the canonical driver of
    /// activation lifetime.
    /// </summary>
    Task ForceDeactivateAsync();
}
