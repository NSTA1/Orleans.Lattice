using Orleans.Lattice;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// Persistent state for a leaf grain. The per-key projection was collapsed out
/// of this row: per-key data now lives in a per-activation in-memory cache
/// (<c>LeafEntryCache</c>) rehydrated from the WAL on every activation, gated by
/// <see cref="ProjectionCheckpointOffset"/>. This persisted row carries only
/// topology (sibling/parent pointers, key range, shard index, split lifecycle),
/// the projection-digest fold (<see cref="ProjectionHash"/>), the checkpoint
/// offsets, outstanding replay-work ledger, snapshot size hint, and the HLC clock
/// plus version vectors. See the reserved
/// <c>[Id(0)]</c> slot note below.
/// <para>
/// Persisted through the Orleans binary serializer
/// (<see cref="ILatticeBinaryPersistedState"/>) rather than the default JSON
/// grain-storage serializer. The JSON path materialises the whole document as
/// one contiguous UTF-16 string at roughly 2.7x the payload, which that
/// interface's own documentation identifies as "the allocation that fails
/// first when a silo is replaying a warm volume under memory pressure". That
/// remedy was applied to <c>LeafSnapshotBlob</c> when it was introduced but
/// not to this type, which is read and written on <b>every</b> leaf
/// activation and carries the deliberately unbounded
/// <see cref="UnresolvedReplayWork"/> ledger - so it was the more exposed of
/// the two, not the less.
/// </para>
/// <para>
/// Safe to mark because the interface's stated criterion holds here: every
/// member of this type carries <c>[Id(n)]</c>, so the binary serializer
/// persists its full state. Reads stay compatible in both directions - rows
/// already written as JSON are detected by payload and still read, and rows
/// written in binary stay readable if this type is later unmarked - so no
/// migration is required.
/// </para>
/// <para>
/// This lowers a constant factor; it does not bound the row. An unbounded
/// <see cref="UnresolvedReplayWork"/> ledger still grows without limit
/// (issue #2304, which records why an age-based reaper is unsafe: a prepare
/// whose decision aged out reads Indeterminate yet may be committed, so
/// discarding it loses an acknowledged write). Nor does it rescue a row
/// already too large to deserialize, because rewriting it in binary requires
/// activating the leaf, and the read that fails happens before any grain code
/// runs.
/// </para>
/// <para>
/// That second limit is the load-bearing one, because the cost this removes
/// lands on <b>activation</b>. A leaf whose activation read exceeds the
/// request timeout cannot be compacted, since compaction must activate it
/// first, so its tombstones are never reclaimed and it only grows - an
/// absorbing state with no escape. Removing the multiplier lowers activation
/// cost and so raises the size at which a leaf enters that state, but it
/// cannot return a leaf that is already in it. Whether the reduction is large
/// enough to matter in practice is <b>unmeasured</b>; treat it as a smaller
/// constant on a hot path, not as a proven remedy for that ratchet.
/// </para>
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.LeafNodeState)]
internal sealed class LeafNodeState : ILatticeBinaryPersistedState
{
    // [Id(0)] previously held a SortedDictionary<string, LwwValue<byte[]>>
    // Entries per-key projection. The persisted leaf row was collapsed:
    // per-key data now lives in a per-activation in-memory cache
    // (LeafEntryCache) rehydrated from the WAL on every activation, and
    // ProjectionCheckpointOffset gates the replay scope. The Id(0) slot is
    // reserved - never reuse it, because doing so would silently shadow
    // pre-step-6 persisted state during a rolling upgrade.

    /// <summary>
    /// Grain identity of the right sibling leaf (for range scans), or <c>null</c>.
    /// A split publishes this link only after the sibling's birth row is durable.
    /// </summary>
    [Id(1)] public GrainId? NextSibling { get; set; }

    /// <summary>Monotonic split lifecycle state.</summary>
    [Id(2)] public SplitState SplitState { get; set; }

    /// <summary>If split has occurred, the key at which this node was split.</summary>
    [Id(3)] public string? SplitKey { get; set; }

    /// <summary>If split has occurred, the grain identity of the new right sibling created by the split.</summary>
    [Id(4)] public GrainId? SplitSiblingId { get; set; }

    /// <summary>The current logical clock for this grain.</summary>
    [Id(5)] public HybridLogicalClock Clock { get; set; }

    /// <summary>
    /// Version vector tracking causal history. Each write advances the local
    /// replica entry to the timestamp stamped on that write, enabling delta
    /// extraction for replication.
    /// </summary>
    [Id(6)] public VersionVector Version { get; set; } = new();

    /// <summary>The tree this leaf belongs to. Used to resolve named <see cref="Orleans.Lattice.LatticeOptions"/>.</summary>
    [Id(7)] public string? TreeId { get; set; }

    /// <summary>Grain identity of the left sibling leaf (for reverse scans), or <c>null</c>.</summary>
    [Id(8)] public GrainId? PrevSibling { get; set; }

    /// <summary>
    /// The version vector as of the last tombstone compaction pass. Entries
    /// that have not changed since this version are skipped during the next
    /// compaction scan, avoiding redundant work.
    /// </summary>
    [Id(10)] public VersionVector LastCompactionVersion { get; set; } = new();

    /// <summary>
    /// During a split, the previous value of <see cref="NextSibling"/> before the
    /// new sibling is born and spliced into the chain. Persisted in Phase 1 so that
    /// <see cref="BPlusTree.Grains.BPlusLeafGrain.CompleteSplitAsync"/> can link the
    /// new sibling into the doubly-linked list even after a crash-recovery.
    /// </summary>
    [Id(9)] public GrainId? OldNextSibling { get; set; }

    /// <summary>
    /// Whether a division of this leaf has published durable intent but has
    /// not yet completed (issue #3265). Written at exactly two places: set
    /// beside the split intent in <c>BPlusLeafGrain.SplitAsync</c>, and
    /// cleared in <c>BPlusLeafGrain.CompleteSplitAsync</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This field exists because every other candidate for the question "is a
    /// division outstanding?" is overloaded, and each overload silently maps
    /// an in-flight split onto the same value as no split at all.
    /// </para>
    /// <list type="bullet">
    /// <item><description>
    /// <see cref="SplitState"/> is a monotone max lattice, so
    /// <c>SplitComplete</c> absorbs the <c>Merge(SplitInProgress)</c> that
    /// opens every later division. It reads "complete" for the rest of a
    /// leaf's life after its first split. That was the original defect.
    /// </description></item>
    /// <item><description>
    /// <see cref="OldNextSibling"/> is assigned as a verbatim copy of
    /// <see cref="NextSibling"/>, so on a leaf whose successor is null it is
    /// itself null, and "split in flight" becomes byte-identical to "no split
    /// in flight". A leaf reaches that shape by splitting and later absorbing
    /// its rightmost successor through the reclaim widen path, which assigns a
    /// nullable successor and does not touch this state.
    /// </description></item>
    /// <item><description>
    /// <see cref="SplitSiblingId"/> and <see cref="SplitKey"/> are nulled by
    /// the absorbed-boundary clear on the reclaim path, so neither survives as
    /// a witness either.
    /// </description></item>
    /// </list>
    /// <para>
    /// Conjoining the overloaded candidates does not cancel the overloads, it
    /// inherits all of them: any single blind term makes the conjunction
    /// blind. Hence a dedicated marker no other concern writes.
    /// </para>
    /// <para>
    /// <b>Do not write this field from any other path.</b> Its entire value is
    /// that its meaning cannot be overloaded, and a second writer would end
    /// that in one commit.
    /// </para>
    /// </remarks>
    [Id(24)] public bool SplitInFlight { get; set; }

    /// <summary>
    /// Highest write-ahead-log offset this leaf's activation-time replay
    /// has SCANNED. Not "applied": replay advances this over entries it
    /// skips as belonging to another leaf's key range or shard, because
    /// the advance sits outside the <c>ShouldApplyDuringReplay</c> filter
    /// (issue #2270). Persisted alongside the
    /// projection so a re-activation can resume replay from
    /// <c>ProjectionCheckpointOffset + 1</c> rather than scanning the
    /// full leaf state. Defaults to <c>0</c> on freshly persisted
    /// state to preserve the published empty-tree digest shape
    /// (<c>digest.CheckpointOffset == 0</c> for an empty leaf).
    /// <para>
    /// Scanned-through is deliberate and load-bearing. A leaf owning no
    /// key in a partition must still advance, or it re-scans that
    /// partition on every activation AND pins the WAL retention floor for
    /// the whole tree, since
    /// <c>LatticeWalGc.ComputeMaterialiserOffsetFloorAsync</c> takes the
    /// MINIMUM of these offsets. Being a minimum is also why running ahead
    /// of applying is safe there: skipping inflates only the checkpoints of
    /// leaves that do not own the entry, while its one owner cannot skip it
    /// and so holds the minimum down until it truly applies. Pinned by
    /// <c>BPlusLeafGrainTests.CheckpointScanSemantics</c>.
    /// </para>
    /// <para>
    /// The "nothing scanned" sentinel is <c>-1</c>, matching
    /// <see cref="IWalStorageProvider.GetHighestOffsetAsync"/>'s
    /// empty-WAL convention. The per-key entry cache is per-activation
    /// only, so a freshly activated leaf
    /// whose persisted checkpoint says "0" but whose cache is empty
    /// would silently skip offset 0 in the WAL on restart. The
    /// activation path
    /// (<see cref="Orleans.Lattice.BPlusTree.Grains.BPlusLeafGrain"/>.<c>OnActivateAsync</c>)
    /// therefore resets the persisted checkpoint to <c>-1</c>
    /// whenever the cache starts empty and no snapshot rehydrate
    /// occurred, ensuring the replay below covers the full readable
    /// window. The operator-driven projection rebuild path
    /// (<c>RebuildLeafProjectionAsync</c>) likewise sets this slot
    /// to <c>-1</c> after clearing the entry cache.
    /// </para>
    /// </summary>
    [Id(11)] public long ProjectionCheckpointOffset { get; set; }

    /// <summary>
    /// Whether <see cref="ProjectionCheckpointOffset"/> holds a value this leaf
    /// actually assigned, as opposed to the CLR type default (issue #2703).
    /// <c>true</c> once the projection has written partition 0's checkpoint at
    /// least once; <c>null</c> on every row persisted before this slot existed,
    /// and on a row whose partition 0 has never been checkpointed at all.
    /// <para>
    /// The slot exists because <see cref="ProjectionCheckpointOffset"/> has no
    /// initializer and so is born <c>0</c> rather than at the <c>-1</c>
    /// "nothing applied" sentinel every other partition uses. A leaf that has
    /// never checkpointed partition 0 is therefore indistinguishable, from the
    /// persisted state alone, from one genuinely checkpointed at offset 0 - and
    /// the serializer omits default-valued members, so the slot is absent from
    /// the payload in both cases rather than being written as an explicit
    /// <c>0</c>. Reading that ambiguous <c>0</c> as real progress skipped the
    /// replay advance that would have recorded the checkpoint, leaving the
    /// partition permanently uncheckpointed.
    /// </para>
    /// <para>
    /// The remedy is additive and nullable ON PURPOSE. Re-defaulting
    /// <see cref="ProjectionCheckpointOffset"/> to <c>-1</c> would change the
    /// meaning of every already-deployed row that omitted the member, silently
    /// converting real progress into "nothing applied". A new nullable slot
    /// instead leaves legacy rows reading exactly as they did, and lets
    /// <c>GetPersistedCheckpointForPartition</c> resolve the remaining
    /// ambiguity conservatively: an unassigned <c>0</c> reports the sentinel, so
    /// the partition re-reads at most one WAL entry and then assigns this slot,
    /// after which it is never ambiguous again.
    /// </para>
    /// </summary>
    [Id(22)] public bool? ProjectionCheckpointOffsetAssigned { get; set; }

    /// <summary>
    /// Incremental XOR-fold projection fingerprint: a 16-byte buffer that holds
    /// the running XxHash128 XOR over per-key contributions of every entry in
    /// the leaf's entry cache. Each entry contributes a deterministic 16-byte
    /// XxHash128 hash (over key, HLC, tombstone flag, expiry, vector clock, and
    /// value - not the observer-relative origin stamp); insertions XOR the contribution in, deletions XOR it
    /// out, and updates XOR out the old contribution and XOR in the new. The
    /// XOR fold is commutative and self-inverse, so the field is mathematically
    /// identical to a fresh walk over the entry cache at every commit
    /// boundary, regardless of the order writes arrived in.
    /// <para>
    /// The public <c>GetProjectionDigestAsync</c> surface chains this field
    /// with the entry count and <see cref="ProjectionCheckpointOffset"/> into a
    /// final XxHash128 block, preserving the published hash shape.
    /// </para>
    /// <para>
    /// <c>null</c> on grain state persisted before this slot was introduced
    /// (or carrying a buffer whose width does not match the current algorithm);
    /// the leaf lazily backfills it (one full walk) on the first mutation or
    /// the first digest read after activation, then maintains it incrementally
    /// thereafter.
    /// </para>
    /// </summary>
    [Id(12)] public byte[]? ProjectionHash { get; set; }

    /// <summary>
    /// Logical chain-shard index this leaf belongs to - i.e. the
    /// <c>shardIndex</c> half of the owning
    /// <c>ShardRootGrain</c>'s <c>{treeId}/{shardIndex}</c> grain key.
    /// Persisted exactly once by <c>SetShardIndexAsync</c>, called by
    /// the shard-root coordinator alongside <see cref="TreeId"/> at
    /// every leaf-create site. Consulted by the activation-time WAL
    /// materialiser to filter out records authored by sibling chain
    /// shards that share a WAL partition - without this slot a leaf
    /// reading a shared WAL partition would absorb every other shard's
    /// keys into its own projection on every reactivation. The slot is
    /// nullable for back-compat with the V1 single-shard layout: a leaf
    /// whose state pre-dates this field decodes as <c>null</c>, and the
    /// materialiser treats that as "apply unconditionally" so the
    /// upgrade-time replay path is unchanged for the V1 single-shard
    /// case (every chain shard is shard 0).
    /// </summary>
    [Id(13)] public int? ShardIndex { get; set; }

    /// <summary>
    /// Inclusive lower bound of this leaf's owned key range, or
    /// <see langword="null"/> when the leaf has no persisted lower
    /// bound (the chain's leftmost leaf, or any leaf whose state
    /// pre-dates this slot). Persisted exactly once at sibling-birth
    /// time by <c>SetKeyRangeAsync</c>, called from
    /// <c>CompleteSplitAsync</c> on the donor leaf. Donor leaves never
    /// call <c>SetKeyRangeAsync</c> for their own slot - they update
    /// <see cref="HighKeyExclusive"/> directly when a split narrows
    /// their range. Consulted by the activation-time WAL materialiser
    /// to filter out records whose key falls outside this leaf's
    /// current ownership range - without this slot a leaf reading the
    /// shared shard WAL partition would absorb every sibling chain
    /// leaf's keys into its own projection on every reactivation. The
    /// slot is nullable for back-compat with the V1 single-leaf
    /// layout: a leaf whose state pre-dates this field decodes as
    /// <see langword="null"/>, and the materialiser treats both
    /// bounds as "no constraint" so the upgrade-time replay path is
    /// unchanged.
    /// </summary>
    [Id(14)] public string? LowKeyInclusive { get; set; }

    /// <summary>
    /// Exclusive upper bound of this leaf's owned key range, or
    /// <see langword="null"/> when the leaf has no persisted upper
    /// bound (the chain's rightmost leaf, or any leaf whose state
    /// pre-dates this slot). Donors narrow their own
    /// <see cref="HighKeyExclusive"/> directly to the split key at
    /// <c>CompleteSplitAsync</c> time; siblings inherit their high
    /// from the donor's pre-split high via <c>SetKeyRangeAsync</c>.
    /// See <see cref="LowKeyInclusive"/> for the legacy-compat /
    /// rebuild semantics shared by both bounds.
    /// </summary>
    [Id(15)] public string? HighKeyExclusive { get; set; }

    /// <summary>
    /// Sorted, distinct set of virtual slot indices whose ownership has
    /// migrated away from this leaf's owning shard. Populated by
    /// <see cref="BPlusTree.Grains.BPlusLeafGrain.MarkSlotsMovedAwayAsync"/>
    /// at the Swap phase of an adaptive shard split. Once a slot is
    /// recorded here, the leaf's read entrypoints (<c>GetAsync</c>,
    /// <c>GetWithVersionAsync</c>, <c>ExistsAsync</c>, <c>GetManyAsync</c>)
    /// return null/false for any key hashing into that slot, sealing the
    /// persistent-orphan read path that the cache-coherence prune pass
    /// cannot reach via the <see cref="Orleans.Lattice.BPlusTree.ILeafCacheGrain"/>
    /// pending-key delegation hole. A later shard-consolidation reclaim can lift
    /// the seal by removing slots from this list.
    /// <para>
    /// <see langword="null"/> in the steady state (no slot has ever moved
    /// away from this leaf), so non-resharded leaves pay zero per-leaf
    /// allocation cost. Lazily allocated the first time
    /// <see cref="BPlusTree.Grains.BPlusLeafGrain.MarkSlotsMovedAwayAsync"/>
    /// fires and the underlying split shape actually changes ownership
    /// of one of this leaf's slots.
    /// </para>
    /// </summary>
    [Id(16)] public int[]? MovedAwaySlots { get; set; }

    /// <summary>
    /// The <see cref="ShardMap.VirtualShardCount"/> in force at the moment
    /// <see cref="MovedAwaySlots"/> was populated. Required to recompute
    /// the slot for an incoming key via
    /// <see cref="ShardMap.GetVirtualSlot(string, int)"/>. <c>null</c>
    /// when <see cref="MovedAwaySlots"/> is empty (the leaf has never
    /// recorded a moved-away slot).
    /// </summary>
    [Id(17)] public int? MovedAwayVirtualShardCount { get; set; }

    /// <summary>
    /// Grain reference to this leaf's parent internal node, or
    /// <see langword="null"/> when this leaf is the shard root (the
    /// flat-tree case where the root is a leaf, or any leaf whose state
    /// pre-dates this slot). Persisted exactly once by
    /// <c>SetParentAsync</c>, called by the shard root at leaf-create
    /// time and re-called on split when a new sibling is grafted
    /// beneath a parent. Consulted whenever the leaf's incremental
    /// <see cref="ProjectionHash"/> changes so the leaf can forward
    /// a <see cref="ChildDigestSnapshot"/> upward to maintain the
    /// chained internal-node fold (an internal-only optimisation
    /// behind the public <see cref="LeafProjectionDigest"/> surface).
    /// </summary>
    [Id(18)] public GrainId? ParentId { get; set; }

    /// <summary>
    /// Per-partition projection-checkpoint offsets when the leaf's
    /// owning tree is configured with <see cref="LatticeOptions.WalPartitions"/>
    /// greater than <c>1</c>. The array is indexed by WAL partition;
    /// each slot holds the highest WAL offset whose mutation has been
    /// durably applied to this leaf's projection from that specific
    /// partition (semantics identical to the legacy scalar
    /// <see cref="ProjectionCheckpointOffset"/> slot, but scoped to a
    /// single partition's offset space).
    /// <para>
    /// <see langword="null"/> in the steady state (single-partition
    /// trees and any leaf whose persisted state pre-dates this slot),
    /// in which case the activation-time materialiser falls back to
    /// the scalar <see cref="ProjectionCheckpointOffset"/> for
    /// partition <c>0</c> only - preserving the legacy single-
    /// partition replay semantics for wire-compat. When non-null, the
    /// array's length is exactly <c>WalPartitions</c> and partition
    /// <c>0</c>'s entry is kept in sync with the scalar slot so a
    /// read by a legacy silo beside this one (or by a legacy-shaped
    /// consumer) degrades gracefully into the single-partition replay
    /// path on read.
    /// </para>
    /// <para>
    /// Per-entry "nothing applied" sentinel is <c>-1</c>, matching the
    /// scalar slot's convention.
    /// </para>
    /// </summary>
    [Id(19)] public long[]? ProjectionCheckpointOffsetsByPartition { get; set; }

    /// <summary>
    /// Durable high-water mark of the strictly-increasing publish sequence this
    /// leaf stamps onto every <see cref="ChildDigestSnapshot"/> it hands its
    /// parent. Persisting it makes the sequence monotonic across activations and
    /// silos: a re-activated (or relocated) leaf resumes above every sequence it
    /// previously emitted, so the parent's staleness guard can never permanently
    /// drop this leaf's publishes because a fresh activation seeded a lower stamp
    /// from a skewed wall clock. Zero on first activation; seeded lazily.
    /// </summary>
    [Id(20)] public long DigestPublishSequence { get; set; }

    /// <summary>
    /// Replay work this leaf's flush ceiling has already advanced past, kept
    /// durably so a resumed replay reconstructs it instead of re-reading it
    /// from the WAL (issue #2165).
    /// <para>
    /// Holds every unresolved saga prepare and every undrained deferred
    /// terminal that sits at or below a persisted checkpoint. Both used to
    /// clamp the ceiling to <c>(offset - 1)</c> for the whole of an
    /// activation, which livelocked any partition that is not the one pass 1
    /// absorbs last: the activation banked nothing, was torn down, and the
    /// next one recomputed the identical pin. Recording the work here is what
    /// makes the advance safe - the entries live in this same state row, so
    /// they are persisted by the very <c>WriteStateAsync</c> that persists the
    /// checkpoint they license, and can never be lost while the checkpoint
    /// that depends on them survives.
    /// </para>
    /// <para>
    /// <see langword="null"/> or empty in the steady state: entries are struck
    /// off when their work resolves (a terminal drains, a saga commits or
    /// aborts), so the list tracks outstanding sagas and undrained terminals,
    /// never the replayed record count. An entry a stored snapshot claims past
    /// without holding its effect is that effect's only other copy, so it stays,
    /// applied, until a later snapshot holds it (issue #6964; see
    /// <see cref="LeafSnapshotBlob.UnappliedReplayRecords"/>). <c>LatticeOptions.MaxDurableUnresolvedReplayWork</c>
    /// bounds the <b>deferred terminals</b>: past that bound a terminal is not
    /// recorded and the ceiling falls back to the pre-#2165 clamping behaviour
    /// for it, which is safe because pass 2 re-reads and drains it. A resident
    /// unresolved <b>prepare</b> is recorded unconditionally and is never
    /// dropped at the bound (issue #2183), because nothing drains a prepare
    /// whose saga never terminates and dropping one would pin the ceiling
    /// permanently. The row is therefore allowed to grow past the bound, and
    /// the crossing is metered and warned rather than capped.
    /// </para>
    /// </summary>
    [Id(21)] public List<UnresolvedReplayWorkEntry>? UnresolvedReplayWork { get; set; }

    /// <summary>
    /// Receiver-side saga prepare txids deliberately discarded from this leaf.
    /// <para>
    /// A poisoned receiver saga is not aborted in the receiver transaction
    /// registry: the next re-seed either ships the source's settled decision rows
    /// or restages the still-in-flight saga whole. The local discard still has to
    /// survive a leaf reactivation before its projection checkpoint has moved
    /// beyond the prepared WAL rows. Entries here tell replay to treat matching
    /// prepared records as already discarded instead of rebuilding
    /// <c>_pendingTx</c>. Partition offsets are best-effort pruning evidence:
    /// when every recorded partition checkpoint has advanced past its offset the
    /// entry can be removed, while entries with no offset remain as the safe
    /// durable backstop.
    /// </para>
    /// </summary>
    [Id(25)] public List<DiscardedSagaPrepare>? DiscardedSagaPrepares { get; set; }

    /// <summary>
    /// One-way record, per WAL partition, that this leaf's snapshot store has
    /// kept a snapshot covering that partition (issue #4634). <see langword="null"/>
    /// or <see langword="false"/> means none ever has.
    /// <para>
    /// Under coverage-gated trim the WAL GC removes a prefix precisely because a
    /// snapshot covers it, so an absent snapshot on a cold start is only proof
    /// that the leaf never had one when this record says so. A partition's entry
    /// is set the first time a snapshot covering it is kept or loaded, and is
    /// made durable by the durable pin flush before it publishes any pin, so the
    /// WAL GC is never licensed to trim behind a snapshot this record does not
    /// name. It lives in the leaf's own row, not a sidecar, so losing it means
    /// losing the checkpoint the cold-start check keys on too. It costs at most
    /// one extra state write per partition per leaf lifetime, and is cleared
    /// only by an operator rebuild that accepts the loss, or with the leaf.
    /// </para>
    /// </summary>
    [Id(26)] public bool[]? SnapshotCoveredPartitions { get; set; }

    /// <summary>
    /// Whether this leaf's row record (<see cref="ILeafRowRecordGrain"/>, issue
    /// #4654) is known to be durable, so <c>PersistAsync</c> writes it only
    /// before the first state write that carries this flag rather than before
    /// every one. A row written before the record existed has this
    /// <see langword="false"/>, and its next write records it.
    /// </summary>
    [Id(27)] public bool RowRecorded { get; set; }

    /// <summary>
    /// The sibling this leaf divided to whose separator the shard root has not
    /// yet acknowledged recording (issue #4795), or <see langword="null"/>.
    /// Persisted in the same write that clears <see cref="SplitInFlight"/>, so
    /// the obligation to link the sibling survives a shard-root fault between
    /// the division returning and the root persisting its link intent. While
    /// set, the next write re-surfaces the division to the root, which links
    /// it idempotently. Written only by the split completion and its
    /// acknowledgement.
    /// </summary>
    [Id(28)] public GrainId? UnlinkedSplitSiblingId { get; set; }

    /// <summary>The separator key of <see cref="UnlinkedSplitSiblingId"/>.</summary>
    [Id(29)] public string? UnlinkedSplitKey { get; set; }

    /// <summary>
    /// Bytes this leaf's persisted snapshot last occupied on the wire, recorded
    /// so the next activation can reserve hydration budget accurately from its
    /// very first moment instead of re-learning the size by overshooting
    /// (issue #2765).
    /// <para>
    /// This is what makes the admission gate's progress <b>durable</b>. Without
    /// it every claim on a cold start begins from the same generic guess, so a
    /// process that died part-way through a storm restarts knowing nothing more
    /// than the one before it did, and the corpus of oversized leaves the gate
    /// exists to shepherd through division is re-measured from scratch on every
    /// restart. With it, the estimate a restart starts from is the size the
    /// previous run actually observed.
    /// </para>
    /// <para>
    /// Stamped in memory only, at snapshot capture and after a successful load,
    /// and persisted by whichever ordinary <c>WriteStateAsync</c> comes next.
    /// It is deliberately never worth a write of its own: forcing a state write
    /// per leaf during a cold-start storm would add exactly the kind of
    /// unbounded concurrent work this issue is about. Zero means "not yet
    /// observed", and the caller falls back to a conservative bound.
    /// </para>
    /// </summary>
    [Id(23)] public long SnapshotLoadHintBytes { get; set; }

    /// <summary>
    /// Whether leaf reclaim has durably closed this leaf to mutations. Kept
    /// until reclaim is safely completed or explicitly abandoned.
    /// </summary>
    [Id(30)] public bool ReclaimRetired { get; set; }

    /// <summary>The successor whose reclaim completion is owed by this leaf.</summary>
    [Id(31)] public GrainId? PendingReclaimSuccessorId { get; set; }

    /// <summary>The successor after <see cref="PendingReclaimSuccessorId"/> in the chain.</summary>
    [Id(32)] public GrainId? PendingReclaimNextId { get; set; }

    /// <summary>
    /// The contribution-function version (<see cref="LeafProjectionDigest.CurrentVersion"/>)
    /// that produced <see cref="ProjectionHash"/>. The fold is maintained
    /// incrementally - each mutation XORs the old entry's contribution out and
    /// the new one in - so it stays correct only while every contribution is
    /// computed by the same function. A leaf whose persisted fold was produced
    /// under another version therefore recomputes it from its entries before
    /// folding anything into it. <c>0</c> on state persisted before this slot,
    /// which is a version-0 fold.
    /// </summary>
    [Id(33)] public int ProjectionHashVersion { get; set; }

    /// <summary>
    /// For a leaf born by a division (#7003): per WAL partition, the offset at or below which the
    /// log holds nothing the leaf needs, so a replay with no checkpoint or snapshot to start from
    /// starts there. It is where the birth pin stands, and the log is trimmed to that pin: a
    /// replay from the log's start could store a snapshot below it, which the next trim passed.
    /// <c>-1</c> when the partition was empty or the donor could not show it. An operator rebuild
    /// that accepts the loss of a snapshot raises a known one to just below the oldest readable
    /// offset. <see langword="null"/> on any other leaf, and after a write by a build that does
    /// not know it: the replay then starts at the log's start.
    /// </summary>
    [Id(34)] public long[]? BirthReadPositions { get; set; }

    /// <summary>
    /// Whether an operator rebuild has vouched for <see cref="BirthReadPositions"/>: what the log
    /// held above them then, the leaf needs, so it refuses to open once that is trimmed. A position
    /// from a birth can lie below the oldest readable offset with nothing lost (#7008).
    /// </summary>
    [Id(35)] public bool BirthReadPositionsRebuilt { get; set; }

    /// <summary>
    /// Per WAL partition, the last offset the log had assigned when the first leaf of the shard was
    /// born (#7009). That leaf logs every row it is given again, so all it needs lies above, and a log
    /// whose oldest record is at most one above has lost none of it. A leaf born by a division takes
    /// over its donor's value: it cannot need what its donor does not. That is lower than where the
    /// log ended at its own birth, because rows and undecided batches it takes over can lie between. One born beside an
    /// undecided batch stores where it would otherwise have started to read (<see cref="BirthReadPositions"/>), as
    /// all but the batch's prepare is logged above that, and it can do without the prepare (#7091).
    /// <see langword="null"/> when it is not known: on a leaf born by a build that does not store it,
    /// or written by one.
    /// </summary>
    [Id(36)] public long[]? LogEndsAtBirth { get; set; }

    /// <summary>
    /// For a leaf born by a division (#7010): the batches that were undecided on the donor on keys that moved
    /// here, and those that are over and marked so (<see cref="BatchOpenElsewhere.HasEnded"/>), because an open one needs their prepares. Only an opening without a snapshot uses it, since a snapshot names those that are left. The log need
    /// not tell: it may be trimmed past a prepare that the donor keeps in its own row. None is added after the birth, and a batch that is over
    /// stays for as long as <see cref="SettledAtBirth"/> is there.
    /// <see langword="null"/> for none, and after a write by a build that does not know it.
    /// </summary>
    [Id(37)] public BatchOpenElsewhere[]? BatchesOpenAtBirth { get; set; }

    /// <summary>
    /// Per WAL partition, whether the leaf held nothing there when it stored its position (#7029). Such a leaf does not
    /// hold the log back until its first snapshot is stored, so the log may be trimmed past that position at any time.
    /// None of what goes then was the leaf's own, and it opens from the oldest record that is left. Without this it
    /// refuses, as it does after a write by a build that does not know it. Not set while a division is under way that
    /// has handed over rows there. Counts no longer once
    /// <see cref="SnapshotCoveredPartitions"/> has the partition. <see langword="null"/> for none.
    /// </summary>
    [Id(38)] public bool[]? HeldNothingAtPosition { get; set; }

    /// <summary>
    /// Whether the leaf has compared its upper bound with where its next leaf begins (issue #7087).
    /// <see langword="null"/> for not yet, also after a write by a build that does not know it. Empty if the leaf ended
    /// there. Otherwise v10.6.0 had left the bound too high, and this is where the next leaf began: the leaf can hold
    /// rows from there on that are not its own, and no read may see them.
    /// </summary>
    [Id(39)] public string? NextLeafBegan { get; set; }

    /// <summary>
    /// Whether a merge of more rows than a leaf holds, as an online copy or the move of a shard's rows makes, has left
    /// this leaf, or the one it is the new half of, over its limit (issue #6997). The shard root that divides it further
    /// may stop. The leaf then asks for its division when it opens. Any other leaf over its limit waits for a write,
    /// also every one that v10.6.0 left behind: a tree full of them would divide while it opens. Costs no write of its
    /// own: it goes with those of the division that follows, and is cleared with the next one after the leaf is within its limit.
    /// </summary>
    [Id(40)] public bool DividesOnAfterMerge { get; set; }

    /// <summary>
    /// For a leaf born by a division: per WAL partition, up to where every batch that had prepared one of its keys
    /// was over by then, but for those in <see cref="BatchesOpenAtBirth"/>. What is left of their changes came with the rows, so their
    /// prepares are passed over when the log is read. It counts only with those names, so an opening from a snapshot clears both and
    /// goes by <see cref="LeafSnapshotBlob.SettledAtBirth"/>. <see langword="null"/> when it is not known, also after a write by
    /// a build that does not store it: every prepare is taken in then.
    /// </summary>
    [Id(41)] public long[]? SettledAtBirth { get; set; }

    /// <summary>
    /// For a leaf born by a division, until its first snapshot has them: the changes of ended atomic batches on its keys whose prepares it may read
    /// above <see cref="SettledAtBirth"/> (issue #7193). A row holds each, or has replaced it since. One that was replaced or deleted before the
    /// birth has no stamp. At most <see cref="Grains.BPlusLeafGrain.MaxSettledChangeBytesAtBirth"/>. One that is missing is taken in again,
    /// as on v10.6.0. <see langword="null"/> for none, and after a write by a build that does not store it.
    /// </summary>
    [Id(42)] public SettledChangeInRow[]? SettledChangesAtBirth { get; set; }
}
