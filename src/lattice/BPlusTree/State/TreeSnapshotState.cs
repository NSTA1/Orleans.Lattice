using Orleans.Lattice;

namespace Orleans.Lattice.BPlusTree.State;

/// <summary>
/// Persistent state for <see cref="Grains.TreeSnapshotGrain"/>.
/// Tracks the progress of an in-flight snapshot operation so that it can be
/// resumed after a silo restart.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.TreeSnapshotState)]
internal sealed class TreeSnapshotState
{
    /// <summary>Whether a snapshot operation is currently in progress.</summary>
    [Id(0)] public bool InProgress { get; set; }

    /// <summary>The current phase of the active shard being processed.</summary>
    [Id(1)] public SnapshotPhase Phase { get; set; }

    /// <summary>
    /// The position in <see cref="ShardIndices"/> of the next source shard to
    /// process (0-based); the shard index itself when <see cref="ShardIndices"/>
    /// is unset.
    /// </summary>
    [Id(2)] public int NextShardIndex { get; set; }

    /// <summary>
    /// Number of consecutive failures for the current shard/phase.
    /// Reset to 0 when the shard advances or the phase changes.
    /// </summary>
    [Id(3)] public int ShardRetries { get; set; }

    /// <summary>The destination tree ID to snapshot into.</summary>
    [Id(4)] public string? DestinationTreeId { get; set; }

    /// <summary>The snapshot mode (online or offline).</summary>
    [Id(5)] public SnapshotMode Mode { get; set; }

    /// <summary>
    /// Unique operation ID for the overall snapshot. Used to generate per-shard
    /// bulk-load operation IDs for idempotency.
    /// </summary>
    [Id(6)] public string? OperationId { get; set; }

    /// <summary>
    /// The total number of shards. Captured at the start of the snapshot so that
    /// it is consistent even if options change mid-operation.
    /// </summary>
    [Id(7)] public int ShardCount { get; set; }

    /// <summary>Whether the snapshot has fully completed.</summary>
    [Id(8)] public bool Complete { get; set; }

    /// <summary>Optional leaf sizing override for the destination tree. Stored for idempotency checks.</summary>
    [Id(9)] public int? MaxLeafKeys { get; set; }

    /// <summary>Optional internal node sizing override for the destination tree. Stored for idempotency checks.</summary>
    [Id(10)] public int? MaxInternalChildren { get; set; }

    /// <summary>
    /// User-visible logical tree ID that this snapshot is being taken on
    /// behalf of. In offline snapshots this equals <c>SourceTreeId</c>
    /// (the source grain's key). In online resize, the source tree is a
    /// physical tree whose logical alias is the user-facing name - the
    /// coordinator passes the logical name here so each source shard's
    /// shadow-forward state carries the correct logical ID for
    /// <see cref="StaleTreeRoutingException"/> diagnostics after the alias
    /// swap. Empty falls back to <c>SourceTreeId</c>.
    /// </summary>
    [Id(11)] public string LogicalTreeId { get; set; } = "";

    /// <summary>
    /// Resume position for the bounded online copy of the shard at
    /// <see cref="NextShardIndex"/>: the key the next pass re-descends onto, or
    /// <see langword="null"/> to start at that shard's leftmost leaf. Cleared
    /// whenever the shard cursor advances, so each shard gets a fresh sweep.
    /// <para>
    /// Only the online mode's copy is resumable. The offline copy assembles the
    /// destination shard bottom-up through
    /// <c>IShardRootGrain.BulkLoadRawAsync</c>, which by contract requires the
    /// complete sorted entry set and an empty destination, so it is a single
    /// atomic build and has no intermediate position to resume from
    /// (issue 1973).
    /// </para>
    /// <para>
    /// A <b>key</b>, never a leaf grain id, for the same reason every other
    /// resume cursor is: a virtual leaf id can activate empty across a pass
    /// boundary and truncate the resumed walk, whereas a key re-descends onto
    /// whichever leaf now owns it.
    /// </para>
    /// <para>
    /// Legacy persisted state decodes the missing slot to <see langword="null"/>,
    /// which is the correct semantic default.
    /// </para>
    /// </summary>
    [Id(12)] public string? CopyCursorKey { get; set; }

    /// <summary>
    /// Whether this snapshot owns the shadow-forward it installs on the source
    /// shards and must release it (<c>IShardRootGrain.ClearShadowForwardAsync</c>)
    /// when the copy completes. Set for a standalone online
    /// <c>SnapshotAsync</c>, whose destination is an independent tree that must
    /// stop receiving the source's writes once the copy is done. Clear for a
    /// coordinator-driven snapshot (<c>SnapshotWithOperationIdAsync</c>, used by
    /// online resize), whose coordinator takes the same shadow-forward on to
    /// its <c>Rejecting</c> phase and clears it itself.
    /// <para>
    /// Legacy persisted state decodes the missing slot to
    /// <see langword="false"/>, which keeps an in-flight coordinator-driven
    /// snapshot's shadow-forward intact across an upgrade.
    /// </para>
    /// </summary>
    [Id(13)] public bool ReleasesShadowForwardOnCompletion { get; set; }

    /// <summary>
    /// The physical tree whose shards this snapshot reads, resolved from the
    /// registry alias of <c>SourceTreeId</c> when the snapshot starts and
    /// pinned for its whole run. A tree that has been resized keeps its
    /// logical id but serves its data from the resized physical copy, while
    /// the shards under its own id are the retired copy; a snapshot addressed
    /// by the logical id must copy the live shards, and must keep addressing
    /// them even if the alias moves before the copy finishes. Empty falls back
    /// to <c>SourceTreeId</c>, which is also what legacy persisted state
    /// decodes to, so an in-flight snapshot started before this slot existed
    /// resumes against the shards it began on.
    /// </summary>
    [Id(14)] public string SourcePhysicalTreeId { get; set; } = "";

    /// <summary>
    /// The physical shard indices the snapshot quiesces, shadow-forwards, and
    /// copies, in ascending order, captured from the source's routing map when
    /// the snapshot starts (see <c>RoutedShardIndices.Resolve</c>). An adaptive
    /// split routes keys to a shard above the pinned <see cref="ShardCount"/>, so
    /// the pinned count alone does not name every shard that holds the tree's
    /// data (issue 3880). While this is set, <see cref="NextShardIndex"/> is a
    /// position in this array rather than a shard index. Legacy persisted state
    /// decodes the missing slot to <see langword="null"/>, which falls back to
    /// <c>0</c> to <c>ShardCount - 1</c>, the set such a snapshot began on.
    /// </summary>
    [Id(15)] public int[]? ShardIndices { get; set; }

    /// <summary>
    /// The source tree's custom routing map when the snapshot started, or
    /// <see langword="null"/> when it still routed by the default map for
    /// <see cref="ShardCount"/>. The destination is registered with the same map,
    /// so each source shard copies into the destination shard with the same
    /// index; the copy drops every entry the map does not route to the shard it
    /// was read from, which is how the sealed copy a split leaves behind on the
    /// shard that gave its slots up is kept out of the destination.
    /// </summary>
    [Id(16)] public ShardMap? SourceShardMap { get; set; }

    /// <summary>
    /// Resume keys for the online copy of shards <b>beyond</b> the one at
    /// <see cref="NextShardIndex"/>, keyed by their position in
    /// <see cref="ShardIndices"/>. The concurrent online drain copies several
    /// shards at once inside one wall-clock-bounded slice (issue 3904), so when
    /// a slice ends part-way through a shard that is not the head, its progress
    /// has to be banked here rather than in <see cref="CopyCursorKey"/>, which
    /// remains the cursor of the head shard alone. A position with no entry
    /// starts at its shard's leftmost leaf. <see langword="null"/> when empty,
    /// which is also what legacy persisted state decodes to.
    /// </summary>
    [Id(17)] public Dictionary<int, string>? DrainCursors { get; set; }

    /// <summary>
    /// Positions in <see cref="ShardIndices"/> <b>beyond</b>
    /// <see cref="NextShardIndex"/> whose online copy has already completed and
    /// whose source shard has been marked drained. A concurrent slice can finish
    /// a later shard before the head one; recording it here lets the head
    /// cursor skip it when the head advances rather than copying it again.
    /// <see langword="null"/> when empty, which is also what legacy persisted
    /// state decodes to.
    /// </summary>
    [Id(18)] public HashSet<int>? DrainedPositions { get; set; }

    /// <summary>
    /// Consecutive phase-timer ticks that faulted without the snapshot
    /// advancing. Reset to zero by any tick that succeeds. When it reaches the
    /// coordinator's failure bound the snapshot is failed terminally (issue
    /// #5464) rather than retried forever with its source locked.
    /// </summary>
    [Id(19)] public int FailedTicks { get; set; }

    /// <summary>
    /// Why the most recent snapshot failed terminally, or <see langword="null"/>
    /// when it completed, was aborted, or is still in flight. Set together with
    /// <see cref="InProgress"/> = <see langword="false"/> and
    /// <see cref="Complete"/> = <see langword="false"/>; cleared when the next
    /// snapshot starts.
    /// </summary>
    [Id(20)] public string? FailureReason { get; set; }

    /// <summary>
    /// When the snapshot first had to wait for a running split or consolidation (UTC ticks),
    /// or <see langword="null"/> when it never had to (issue #6995). Saved so that a restart
    /// does not begin the bounded wait again; earlier versions ignore it.
    /// </summary>
    [Id(21)] public long? MigrationWaitStartedTicks { get; set; }

    /// <summary>
    /// The atomic batches that were committed, but not carried out on every shard, when an offline
    /// snapshot had locked its source (issue #7111). Every shard is copied by this one answer, so a batch
    /// that commits while the shards are copied one after the other is not on some of them only.
    /// <see langword="null"/> for an online snapshot, and for an offline one that an earlier version has
    /// locked: each of its shards asks for the decisions itself.
    /// </summary>
    [Id(22)] public List<Guid>? CommittedBatches { get; set; }
}

/// <summary>
/// The phase of snapshot processing for the current shard.
/// </summary>
[GenerateSerializer]
[Alias(TypeAliases.SnapshotPhase)]
internal enum SnapshotPhase
{
    /// <summary>
    /// All source shards need to be marked as deleted (offline mode only).
    /// This is the initial phase for offline snapshots - persisted before any
    /// external side effects so that a crash before shard marking can be recovered.
    /// </summary>
    Lock = 0,

    /// <summary>
    /// The shard needs to be copied: drain live entries from the source shard's
    /// leaf chain into memory, then bulk-load into the destination shard.
    /// </summary>
    Copy = 1,

    /// <summary>
    /// The source shard needs to be unmarked as deleted (offline mode only).
    /// In online mode this phase is skipped.
    /// </summary>
    Unmark = 2,

    /// <summary>
    /// All source shards need to begin shadow-forwarding to the destination
    /// tree (online mode only). This is the initial phase for online
    /// snapshots - every shard must transition to
    /// <c>ShadowForwardPhase.Draining</c> before any drain reader starts,
    /// so that live writes landing during drain are mirrored to the
    /// destination.
    /// </summary>
    ShadowBegin = 3,
}
