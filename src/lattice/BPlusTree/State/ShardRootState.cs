using Orleans.Lattice;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// Persistent state for the shard root grain. Tracks whether the root of this
/// shard is currently a leaf or has been promoted to an internal node.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.ShardRootState)]
internal sealed class ShardRootState
{
    /// <summary>The grain identity of the current root node (leaf or internal).</summary>
    [Id(0)] public GrainId? RootNodeId { get; set; }

    /// <summary>
    /// Whether the current root is a leaf (<c>true</c>) or internal node (<c>false</c>).
    /// <para>
    /// Deliberately has NO property initializer. The grain-storage serializer omits
    /// members equal to the type default, so a non-default initializer here would
    /// resurrect an omitted <c>false</c> as <c>true</c> on load - silently turning an
    /// internal root into a claimed leaf root (issue 899 / issue 1883). Every write
    /// path assigns this explicitly, so the default is only ever observed for a shard
    /// with no root yet, where <see cref="RootNodeId"/> is <see langword="null"/> and
    /// the flag is not consulted.
    /// </para>
    /// </summary>
    [Id(1)] public bool RootIsLeaf { get; set; }

    /// <summary>
    /// If a root promotion is in progress, the split result that triggered it.
    /// Persisted before creating the new root so that a crash-retry can resume.
    /// </summary>
    [Id(2)] public SplitResult? PendingPromotion { get; set; }

    /// <summary>
    /// Whether <see cref="RootIsLeaf"/> was <c>true</c> when the pending promotion
    /// started. Used to pass the correct <c>childrenAreLeaves</c> value when
    /// creating the new internal root.
    /// </summary>
    [Id(3)] public bool PendingPromotionRootWasLeaf { get; set; }

    /// <summary>
    /// If a bulk-append graft is in progress, the intent record describing the
    /// new leaves and separators to wire into the existing tree. Persisted before
    /// mutating the tree so that a crash-retry can resume the graft.
    /// </summary>
    [Id(4)] public PendingBulkGraft? PendingBulkGraft { get; set; }

    /// <summary>
    /// The operation ID of the last successfully completed bulk operation on this shard.
    /// Used for idempotency - if a retry arrives with the same ID, it is a no-op.
    /// </summary>
    [Id(5)] public string? LastCompletedBulkOperationId { get; set; }

    /// <summary>
    /// Whether this shard has been soft-deleted. When <c>true</c>, all reads and writes
    /// throw <see cref="InvalidOperationException"/>.
    /// </summary>
    [Id(6)] public bool IsDeleted { get; set; }

    /// <summary>
    /// Whether this shard's tree has been registered in the
    /// <see cref="LatticeConstants.RegistryTreeId"/> registry tree.
    /// Set once on first write; avoids redundant registration calls on
    /// subsequent operations.
    /// </summary>
    [Id(7)] public bool IsRegistered { get; set; }

    /// <summary>
    /// Non-null when this shard is participating in a slot migration as
    /// the source, either for an adaptive split or as a consolidation donor.
    /// Drives shadow-write and reject-routing behaviour on the
    /// hot path of every operation. Cleared once the split coordinator
    /// completes the post-cleanup phase.
    /// </summary>
    [Id(8)] public ShardSplitInProgress? SplitInProgress { get; set; }

    /// <summary>
    /// Virtual slots that this shard has split away to other physical shards
    /// (key = virtual slot, value = new owner shard index). Accumulated on split
    /// completion and reduced again when a later consolidation reclaims slots.
    /// <para>
    /// Used by the hot-path reject gate after <see cref="SplitInProgress"/>
    /// has been cleared so that stale <c>LatticeGrain</c> activations whose
    /// cached <c>ShardMap</c> still routes to this shard always observe a
    /// <see cref="StaleShardRoutingException"/> and refresh their map. Without
    /// this, a stale <see cref="Orleans.Concurrency.StatelessWorkerAttribute"/> activation could
    /// indefinitely return orphan data from a slot it no longer owns.
    /// </para>
    /// </summary>
    [Id(9)] public Dictionary<int, int> MovedAwaySlots { get; set; } = new();

    /// <summary>
    /// The virtual shard count under which <see cref="MovedAwaySlots"/> entries
    /// were recorded. Once a split completes for this shard, all subsequent
    /// splits of the same tree must use the same virtual shard count;
    /// otherwise the recorded slot indices would lose meaning.
    /// </summary>
    [Id(10)] public int? MovedAwayVirtualShardCount { get; set; }

    /// <summary>
    /// Non-null when this shard is participating in an online tree-level
    /// operation (e.g. online resize) as the <em>source</em>. Drives
    /// parallel shadow-forwarding of each last-writer-wins mutation (not a
    /// typed CRDT delta or a bulk append) to the shard with the same index on
    /// <c>ShadowForwardState.DestinationPhysicalTreeId</c>, and post-swap
    /// rejection of new operations with <see cref="StaleTreeRoutingException"/>.
    /// Cleared by the coordinator after the destination tree has been
    /// promoted to the primary alias and the source is safe to tear down.
    /// <para>
    /// A <c>null</c> value is the steady state - no online operation is in
    /// flight for this shard. Adding this slot is backward-compatible with
    /// Orleans serialization: activations persisted before this field was
    /// introduced deserialize with <c>ShadowForward = null</c>, which is
    /// the correct "no operation in flight" state.
    /// </para>
    /// </summary>
    [Id(11)] public ShadowForwardState? ShadowForward { get; set; }

    /// <summary>
    /// Map of leaf grain ids on this shard to the
    /// <see cref="HybridLogicalClock"/> at which the leaf was most recently
    /// marked dirty by a routed <c>Delete</c> mutation. Populated by
    /// <c>ShardRootGrain.MarkLeafDirtyAsync</c> as deletes route through this
    /// shard, and consumed by <c>TombstoneCompactionGrain</c> via
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.GetDirtyLeavesSinceLastCompactionAsync"/>
    /// to skip activating leaves with nothing to reap. The per-entry HLC
    /// gates <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.ClearDirtyLeavesUpToAsync"/> so a
    /// delete that arrives during the in-flight pass is preserved for the
    /// next pass instead of being silently dropped.
    /// <para>
    /// Bounded by the shard's leaf count. Persists alongside the rest of the
    /// shard-root state so a silo restart does not lose pending dirty signal.
    /// </para>
    /// </summary>
    [Id(12)] public Dictionary<string, HybridLogicalClock> DirtyLeavesSinceLastCompaction { get; set; } = new();

    /// <summary>
    /// HLC watermark below which the dirty-set has been drained. The
    /// compaction coordinator passes this value to
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.ClearDirtyLeavesUpToAsync"/> after a
    /// successful shard pass; entries whose mark HLC compares as
    /// less-than-or-equal to the watermark are removed, while entries
    /// marked with a strictly greater HLC are preserved.
    /// </summary>
    [Id(13)] public HybridLogicalClock LastDirtyAdvance { get; set; }

    /// <summary>
    /// Non-null when this shard's physical tree has been superseded by a
    /// shadow-cutover restore but retained in place for revert. Drives the
    /// hot-path redirect gate (<c>ThrowIfRetainedRedirect</c>): a
    /// logical-alias-routed operation is refused with
    /// <see cref="StaleTreeRoutingException"/> so a stale
    /// <c>LatticeGrain</c> routing activation self-heals onto the destination
    /// tree, while direct-physical access and internal maintenance keep
    /// reading the retained snapshot. A <c>null</c> value is the steady state.
    /// Adding this slot is backward-compatible with Orleans serialization:
    /// state persisted before this field was introduced deserializes with
    /// <c>RetainedRedirect = null</c>, which is the correct "not superseded"
    /// state.
    /// </summary>
    [Id(14)] public RetainedRedirectState? RetainedRedirect { get; set; }

    /// <summary>
    /// Identifier of the cross-cluster saga that has write-fenced this shard,
    /// or <c>null</c> when no fence is engaged (the steady state). While
    /// non-<c>null</c> and the current UTC wall clock is before
    /// <see cref="WriteFenceDeadlineTicks"/>, every mutation routed through
    /// this shard is refused with a
    /// <see cref="Orleans.Lattice.LatticeWriteFencedException"/>; reads are
    /// unaffected. Set by
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.EngageWriteFenceAsync"/>
    /// and cleared by
    /// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.LiftWriteFenceAsync"/>.
    /// <para>
    /// Adding this slot is backward-compatible: activations persisted before
    /// the field existed deserialize with <c>WriteFenceSagaId = null</c>, the
    /// correct "no fence engaged" state.
    /// </para>
    /// </summary>
    [Id(15)] public string? WriteFenceSagaId { get; set; }

    /// <summary>
    /// Absolute UTC tick at which the write fence self-lifts even if no
    /// terminal saga decision arrives. Sized for the short cutover window so a
    /// coordinator crash mid-saga never strands the tree write-fenced forever:
    /// the hot-path gate treats a fence whose deadline has passed as lifted.
    /// Meaningful only while <see cref="WriteFenceSagaId"/> is non-<c>null</c>.
    /// </summary>
    [Id(16)] public long WriteFenceDeadlineTicks { get; set; }

    /// <summary>
    /// Bounded snapshot of this shard's leaf-access frequency histogram, used to
    /// rank which leaf caches to pre-warm after the shard root reactivates.
    /// Written by a coalescing timer (and once more on clean deactivation)
    /// rather than per read, so the read path never pays a storage write for it.
    /// <para>
    /// <see langword="null"/> until the pre-warm model has observed traffic,
    /// and never written while leaf-cache pre-warm is disabled
    /// (<see cref="LatticeOptions.LeafCachePreWarmCount"/> is <c>0</c>; it is
    /// on by default). Adding this slot
    /// is backward-compatible: state persisted before the field existed
    /// deserializes with <c>LeafAccessModel = null</c>, which restores an empty
    /// model and simply pre-warms nothing until traffic re-populates it.
    /// </para>
    /// </summary>
    [Id(17)] public LeafAccessModelSnapshot? LeafAccessModel { get; set; }

    /// <summary>
    /// The leaf most recently probed by this shard's scan-page
    /// stranded-leaf recovery, as its grain identity, or <see langword="null"/>
    /// when no recovery probe has been applied (issue #3016).
    /// <para>
    /// Paired with <see cref="StrandedScanRecoveries"/>, and durable for a
    /// reason that does not apply to the consecutive-stall run the
    /// classification is derived from. That run counts how many times
    /// <em>this activation</em> attached to one parked coalesced read and got
    /// nowhere, and the remedy it selects - dropping that entry - acts on
    /// activation-scoped state, so scoping the run to the activation is
    /// correct. This pair counts something else: how many times the remedy has
    /// been applied to this leaf. It does not record whether the probe helped. A fresh
    /// activation holds no coalesced reads, so its eviction is a no-op by
    /// construction and its first stall is indistinguishable from a first-ever
    /// stall - which is precisely why that evidence cannot live in the
    /// activation that gathers it.
    /// </para>
    /// <para>
    /// Adding this slot is backward-compatible: state persisted before the
    /// field existed deserializes with <c>StrandedScanLeafId = null</c>, the
    /// correct "nothing has ever been probed" state.
    /// </para>
    /// </summary>
    [Id(18)] public string? StrandedScanLeafId { get; set; }

    /// <summary>
    /// How many times the stranded-leaf recovery has been applied to
    /// <see cref="StrandedScanLeafId"/>, across every activation of this shard
    /// root (issue #3016). Reset to one whenever a different leaf is
    /// probed, so it is always a count for the leaf currently named.
    /// <para>
    /// One means the recovery has just been applied for the first time and may
    /// yet take. Greater than one records earlier probes, possibly before a
    /// successful scan, since this count is not cleared on progress. It cannot
    /// localise a fault or rule out eventual convergence (issue #3521).
    /// </para>
    /// </summary>
    [Id(19)] public int StrandedScanRecoveries { get; set; }

    /// <summary>
    /// Child links this shard owes to the tree: separators produced by a split
    /// that have been made durable on the splitting node but not yet accepted
    /// by the parent that is supposed to route to them (issue #3265).
    /// <para>
    /// <b>Why this has to be durable.</b> A leaf split commits in three
    /// durable steps - the sibling is created and persisted, it is spliced into
    /// the sibling chain, and it publishes a WAL materialiser pin - and then
    /// returns a <see cref="SplitResult"/> asking its caller to link it into the
    /// parent. Before this field existed, that request lived only in a local
    /// variable inside the shard root's propagation loop. Every step that
    /// creates the sibling is durable and the one step that makes it
    /// <em>reachable</em> was not, so any failure in the loop forfeited the
    /// linkage permanently: the sibling survives, spliced into the chain and
    /// holding a pin, but no descent path reaches it.
    /// </para>
    /// <para>
    /// Such a leaf can never advance its pin, and <b>both dispositions of that
    /// pin wedge the tree</b> - at <c>-1</c> the block-pin branch stops the trim
    /// tree-wide, and at <c>&gt;= 0</c> it freezes the durable offset floor. Trim
    /// is upstream of compaction, so the tree's write-ahead log then grows
    /// without any bound at all. The pin's value is not the defect; a leaf that
    /// is not in the tree holding a pin at all is the defect, and no gate on any
    /// pin-publication site can fix that.
    /// </para>
    /// <para>
    /// Recorded before the parent is asked and cleared once the whole ancestor
    /// chain has accepted, so an entry surviving here means the link is still
    /// owed. <c>ResumePendingChildLinksAsync</c> replays it on the next
    /// operation. Replay is safe because
    /// <c>BPlusInternalGrain.AcceptSplitAsync</c> is idempotent on the
    /// separator/child pair.
    /// </para>
    /// <para>
    /// Adding this slot is backward-compatible: state persisted before the field
    /// existed deserializes to an empty list, the correct "nothing owed" state.
    /// </para>
    /// </summary>
    [Id(20)] public List<PendingChildLink> PendingChildLinks { get; set; } = new();

    /// <summary>
    /// Leaves this shard has taken out of the tree but whose grain state it
    /// has not yet confirmed removed from storage (issue #2207).
    /// <para>
    /// <b>Why this has to be durable.</b> Empty-leaf reclaim and orphaned-leaf
    /// repair both remove a leaf in the same order: the predecessor absorbs it
    /// in a compare-and-swap, routing to it is retired, and only then is the
    /// leaf's own state cleared. Once the swap has committed, nothing can reach
    /// the leaf again - every later walk discovers leaves by routing and by the
    /// sibling chain, and it is on neither. Before this field existed, a clear
    /// that failed at that point was logged and swallowed, so the leaf's storage
    /// row, its replay barrier and its WAL materialiser pin survived with no
    /// path left by which any pass could find them to try again.
    /// </para>
    /// <para>
    /// Recorded once the leaf is out of the tree and before its clear is
    /// attempted, removed once the clear has succeeded. An entry surviving here
    /// means the clear is still owed: the next empty-leaf reclaim pass (and the
    /// next non-dry-run orphaned-leaf repair) re-attempts it, and a tree purge
    /// clears every entry before it clears this state. Re-clearing is safe
    /// because <c>IBPlusLeafGrain.ClearGrainStateAsync</c> is idempotent: a leaf
    /// whose state is already gone activates empty and clears nothing.
    /// </para>
    /// <para>
    /// Adding this slot is backward-compatible: state persisted before the field
    /// existed deserializes to an empty list, the correct "nothing owed" state.
    /// </para>
    /// </summary>
    [Id(21)] public List<GrainId> PendingLeafClears { get; set; } = new();

    /// <summary>
    /// Whether an online shard consolidation has retired this shard: its
    /// virtual slots were folded onto a survivor, the routing map no longer
    /// references it, and <c>IShardRootGrain.RetireAsync</c> has released (or is
    /// releasing) its storage.
    /// <para>
    /// A retired shard keeps only its routing tombstone -
    /// <see cref="MovedAwaySlots"/> and <see cref="MovedAwayVirtualShardCount"/> -
    /// so a caller still holding a pre-fold <see cref="ShardMap"/> is redirected
    /// rather than served. Every leaf and internal node is cleared, which also
    /// retires the leaves' WAL materialiser pins, and the shard never creates a
    /// new root: a routed operation is refused with
    /// <see cref="StaleShardRoutingException"/> and a range-read page returns
    /// empty, so the caller's map-version reconciliation re-reads the data from
    /// its current owner.
    /// </para>
    /// <para>
    /// Set and persisted <em>before</em> the storage walk starts, so a crash part
    /// way through leaves the shard refusing traffic and the walk resumable by
    /// re-issuing <c>RetireAsync</c>. Adding this slot is backward-compatible:
    /// state persisted before the field existed deserializes to <c>false</c>.
    /// </para>
    /// </summary>
    [Id(22)] public bool IsRetired { get; set; }

    /// <summary>
    /// <see langword="true"/> once <c>IShardRootGrain.PurgeAsync</c> has purged
    /// this shard: the purge tombstone (issue #4503). Every other field is at its
    /// default, so the shard holds no data and mirrors nowhere.
    /// <para>
    /// A purge used to delete the shard's row, so a routing activation that still
    /// cached this physical copy - a resized tree's old copy, a discarded copy, a
    /// restore shadow - met a fresh, empty shard after the purge: a read answered
    /// empty and a write was accepted on a copy nothing reads again. The tombstone
    /// keeps the refusal the soft-delete window gave. While it is set, a routed
    /// call is served only when the registry resolves the router's logical tree
    /// to this copy, and is refused with <see cref="StaleTreeRoutingException"/>
    /// otherwise; a call with no routed stamp is served only when this id is
    /// registered and not aliased elsewhere, and is otherwise answered as the
    /// empty purged tree (a read) or refused with
    /// <see cref="LatticeTreePurgedException"/>. A call the registry does admit -
    /// the id was deliberately reused (issue #3940) - lifts the tombstone.
    /// </para>
    /// <para>
    /// Not set on a system tree. Adding this slot is backward-compatible: state
    /// persisted before the field existed deserializes to <c>false</c>, and a
    /// purge by an earlier build left no row at all.
    /// </para>
    /// </summary>
    [Id(23)] public bool IsPurged { get; set; }

    /// <summary>
    /// Whether this shard refuses reads because a receiver snapshot bootstrap is
    /// draining into the tree (issue #4526). Set on every shard of the tree before
    /// the drain applies its first entry and cleared only after it has applied the
    /// last, so no reader observes a partial import; a failed drain leaves it set.
    /// Writes are unaffected. Adding this slot is backward-compatible: state
    /// persisted before the field existed deserializes to <c>false</c>.
    /// </summary>
    [Id(24)] public bool BootstrapReadFenced { get; set; }

    /// <summary>
    /// The leaves whose row records a completed purge of this shard marked as
    /// cleared by the purge, still to be deleted (issue #4700). Written in the same
    /// write as the purge tombstone, and dropped once every record is deleted, so a
    /// purge that dies after its tombstone leaves the work for its retry. Purge
    /// recovery never reads it: each cleared leaf carries its own mark.
    /// <para>
    /// <c>[Id(25)]</c> held the shard-wide <c>LeafClearsBegun</c> flag, retired by
    /// issue #4700 and never to be reused.
    /// </para>
    /// </summary>
    [Id(26)] public List<GrainId>? PurgeClearedLeafRecords { get; set; }

    /// <summary>
    /// Redirects for other logical aliases that left this physical copy.
    /// Kept alongside <see cref="RetainedRedirect"/> so moving one alias does
    /// not erase the stale-routing fence of another alias of the same copy.
    /// </summary>
    [Id(27)] public Dictionary<string, RetainedRedirectState>? AdditionalRetainedRedirects { get; set; }

    /// <summary>Prior logical redirects displaced by a fence, for operation-owned pre-publication rollback.</summary>
    [Id(28)] public Dictionary<string, RetainedRedirectState>? PreviousRetainedRedirects { get; set; }

    /// <summary>
    /// The registry lineage of the incarnation this shard was seeded under, when that
    /// registration re-created a purged id (<see cref="TreeRegistryEntry.RecreatedAfterPurge"/>,
    /// issue #6903); <see langword="null"/> on every other shard. While it is set, a
    /// routed call must carry the same lineage, so a router still holding the purged
    /// tree's shard map is refused and refreshes instead of placing writes on shards
    /// the new map never reads. A purge replaces the whole state with its tombstone,
    /// which clears it. Adding this slot is backward-compatible: state persisted
    /// before the field existed deserializes to <see langword="null"/>.
    /// </summary>
    [Id(29)] public Guid? IncarnationLineage { get; set; }

    /// <summary>
    /// The shard fold whose saga prepares this shard takes into slots it still has sealed
    /// (issue #6987), or <see langword="null"/>. An earlier version ignores and may drop it; the
    /// prepares are then refused, as on that version, until the fold's coordinator repeats it.
    /// </summary>
    [Id(30)] public FoldAdmission? FoldAdmission { get; set; }

    /// <summary>
    /// The bulk loads that have begun to make leaves and have not published their tree (issue #7139). The write that
    /// publishes it takes the load out; one that stays has broken off, and its leaves and parents are cleared if it is not
    /// made again. A shard root on 10.6.0 drops the list, and what such a load made then stays, as on that version.
    /// </summary>
    [Id(31)] public List<BulkLoadBegun>? BulkLoadsBegun { get; set; }

    /// <summary>
    /// The root that a bulk load has replaced, until the rows that batch writes stored there beside the load have moved to
    /// the loaded tree (issue #7149), or <see langword="null"/>. Stored by the write that stores the new root. A shard root
    /// on 10.6.0 drops it, and the rows are then found once the loaded leaves have read the log, as on that version.
    /// </summary>
    [Id(32)] public ReplacedRoot? ReplacedRoot { get; set; }

    // [Id(25)] RESERVED: the retired shard-wide LeafClearsBegun flag (issue #4700).
    // State persisted by an older silo still carries it; never reuse this slot.
}

/// <summary>
/// One split separator that is durable on the splitting node but not yet
/// accepted by the ancestors that must route to it (issue #3265).
/// </summary>
/// <remarks>
/// The whole remaining ancestor chain is captured, not just the immediate
/// parent, so a resume can re-run the propagation exactly as the original
/// in-memory loop would have: a parent that overflows while accepting promotes
/// to <em>its</em> parent, and a resume that knew only the immediate parent
/// would have to rediscover that chain by descent - on a topology the
/// interrupted link is itself the reason to distrust.
/// </remarks>
[GenerateSerializer]
[Alias(TypeAliases.PendingChildLink)]
[Immutable]
internal sealed record PendingChildLink
{
    /// <summary>The separator key promoted out of the split.</summary>
    [Id(0)] public required string PromotedKey { get; init; }

    /// <summary>The grain identity of the newly created right sibling.</summary>
    [Id(1)] public required GrainId ChildId { get; init; }

    /// <summary>
    /// Whether <see cref="ChildId"/> is a leaf. Carried so a resume can
    /// reconstruct the original <see cref="SplitResult"/> faithfully, including
    /// for a root promotion, rather than re-deriving it from a shard-root flag
    /// an interleaved turn may have flipped since.
    /// </summary>
    [Id(2)] public bool ChildIsLeaf { get; init; }

    /// <summary>
    /// The ancestors that still had to accept this separator, nearest first -
    /// the contents of the descent path at the moment the split was produced.
    /// </summary>
    /// <remarks>
    /// Retained for wire and storage compatibility only. Since issue #3523 a
    /// pending link is delivered by a fresh descent from the current root, and
    /// never to a recorded ancestor, because a path captured before an
    /// interleaved split or root promotion names the wrong parent. New records
    /// write an empty list, and a non-empty list read from older state is
    /// ignored.
    /// </remarks>
    [Id(3)] public required List<GrainId> Ancestors { get; init; }
}

/// <summary>
/// Per-leaf byte-accurate storage footprint snapshot published by a leaf
/// grain to its owning shard root. The pair feeds the shard root's
/// activation-scoped running <c>LeafStateBytesTotal</c> /
/// <c>SnapshotBytesTotal</c> so the byte-accurate storage-usage aggregator
/// can read the shard total in O(1) rather than walking the leaf chain on
/// every dashboard scrape. Activation-scoped (not persisted): a shard root
/// that reactivates starts with zero totals and converges as leaves
/// re-publish on their next commit; the operator-driven
/// <see cref="Orleans.Lattice.BPlusTree.IShardRootGrain.RefreshLeafByteFootprintsAsync"/>
/// re-anchors the totals exactly when an authoritative figure is needed.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.LeafByteFootprint)]
[Immutable]
internal readonly record struct LeafByteFootprint
{
    /// <summary>
    /// Sentinel published by a leaf that has been removed from the shard
    /// (split-donated or merged-away). The shard root drops the leaf's
    /// entry from its activation-scoped footprint map and subtracts the
    /// leaf's last-known totals from the running sums.
    /// </summary>
    public static readonly LeafByteFootprint Removed = new() { StateBytes = -1, SnapshotBytes = -1 };

    /// <summary>Per-leaf state-byte footprint (UTF-8 key + value bytes per row).</summary>
    [Id(0)] public long StateBytes { get; init; }

    /// <summary>Per-leaf snapshot-byte footprint; <c>0</c> when the leaf has no captured snapshot.</summary>
    [Id(1)] public long SnapshotBytes { get; init; }

    /// <summary>
    /// Per-leaf live (non-tombstone) key count, fed into the shard root's
    /// activation-scoped live-key total that backs the per-tree admission
    /// aggregate. Best-effort: a time-expired-but-not-yet-reaped entry is still
    /// counted as live until compaction reaps it, and the shard total is
    /// re-anchored to the exact figure on the operator-driven deep refresh.
    /// Ignored on the <see cref="Removed"/> sentinel (the shard subtracts the
    /// leaf's last-known total in that case).
    /// </summary>
    [Id(2)] public long LiveKeys { get; init; }
}

/// <summary>
/// Intent record for a bulk-append graft that has been committed to state but
/// not yet fully wired into the tree. Contains all the information needed to
/// resume the graft after a crash.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.PendingBulkGraft)]
[Immutable]
internal sealed record PendingBulkGraft
{
    /// <summary>Unique operation ID for idempotency.</summary>
    [Id(0)] public required string OperationId { get; init; }

    /// <summary>The GrainId of the existing rightmost leaf to wire the first new leaf to.</summary>
    [Id(1)] public required GrainId ExistingRightmostLeafId { get; init; }

    /// <summary>Separators and leaf IDs for the new leaves, in order.</summary>
    [Id(2)] public required List<GraftEntry> NewLeaves { get; init; }

    /// <summary>Whether the root was a leaf when the graft started.</summary>
    [Id(3)] public required bool RootWasLeaf { get; init; }

    /// <summary>
    /// Whether a projection rebuild had to open one of the new leaves, which may lack entries since (issue #7122). The
    /// operation is then not recorded as complete with its graft: made again, it writes every entry once more. A shard
    /// root on 10.6.0 does not know it and records the operation as before.
    /// </summary>
    [Id(4)] public bool EntriesMayBeMissing { get; init; }
}

/// <summary>
/// A bulk load that has begun and has not published its tree. The ids of its leaves and parents follow from this.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.BulkLoadBegun)]
[Immutable]
internal sealed record BulkLoadBegun
{
    /// <summary>The load's operation id.</summary>
    [Id(0)] public required string OperationId { get; init; }

    /// <summary>Whether it is a raw load, whose leaves have other ids.</summary>
    [Id(1)] public bool IsRaw { get; init; }

    /// <summary>The most leaves that an attempt has begun to make.</summary>
    [Id(2)] public int LeafCount { get; init; }

    /// <summary>The fewest children per parent that an attempt went by; 0 when the parents are part of the tree.</summary>
    [Id(3)] public int MaxChildren { get; init; }
}

/// <summary>The root of a shard that a bulk load has replaced.</summary>
[GenerateSerializer]
[Alias(TypeAliases.ReplacedRoot)]
[Immutable]
internal sealed record ReplacedRoot
{
    /// <summary>The old root.</summary>
    [Id(0)] public required GrainId RootId { get; init; }

    /// <summary>Whether it was a leaf, and not the parent of leaves.</summary>
    [Id(1)] public bool WasLeaf { get; init; }
}

/// <summary>
/// A single leaf in a pending bulk graft - its separator key and grain identity.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.GraftEntry)]
[Immutable]
internal sealed record GraftEntry
{
    [Id(0)] public required string SeparatorKey { get; init; }
    [Id(1)] public required GrainId LeafId { get; init; }

    /// <summary>
    /// Set on the first entry handed to <c>NarrowHighKeyAsync</c>, never stored: the leaf links
    /// this entry only if it is the last leaf, and names its successor otherwise (issue #7090).
    /// A shard root on 10.6.0 does not set it and would not understand the refusal.
    /// </summary>
    [Id(2)] public bool AttachOnlyAtEnd { get; init; }
}
