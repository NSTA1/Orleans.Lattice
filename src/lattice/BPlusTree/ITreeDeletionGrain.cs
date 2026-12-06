
namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// A grain responsible for managing tree-level soft deletion and deferred purge.
/// One activation exists per tree id, keyed by <c>{treeId}</c>. A logical delete
/// of an aliased tree resolves the alias, validates that the target was derived
/// from this tree and is aliased by no other, pins it, and delegates the shard
/// marks and purge to the target's own deletion grain; physical retirement of a
/// resized copy is silent and does not make the logical tree deleted.
/// When a tree is deleted, this grain marks the shards as deleted and registers
/// a reminder that fires after <see cref="LatticeOptions.SoftDeleteDuration"/>.
/// When the reminder fires, it walks every shard (using the same timer-per-shard
/// pattern as <see cref="ITombstoneCompactionGrain"/>) and permanently purges
/// all leaf and internal node state.
/// </summary>
[Alias(TypeAliases.ITreeDeletionGrain)]
internal interface ITreeDeletionGrain : IGrainWithStringKey
{
    /// <summary>
    /// Initiates a soft delete of the logical tree, pinning its current owned
    /// alias target independently of any retired copy. Marks all target shards as deleted so that
    /// subsequent reads and writes throw <see cref="InvalidOperationException"/>.
    /// Registers a reminder to purge the tree after the configured soft-delete
    /// duration. Idempotent - calling again on an id already recorded as deleted
    /// is a no-op, including an id whose record is a resize's retired first copy
    /// or a purged tree, even when a live tree now answers to the id.
    /// </summary>
    Task DeleteTreeAsync();

    /// <summary>
    /// Soft-deletes the physical tree a resize retired when that physical
    /// tree's id is also the id of the live logical tree - the original copy a
    /// tree's first resize replaces, which carries the logical id while the
    /// logical tree now resolves through an alias to the resized copy. Marks
    /// the retired shards deleted and schedules their purge exactly as
    /// <see cref="DeleteTreeAsync"/> does, but leaves the registry entry and the
    /// tombstone compaction schedule under this id in place, because both
    /// belong to the live logical tree: the purge that follows reclaims the
    /// retired shards and never unregisters the logical tree. Idempotent.
    /// </summary>
    Task DeleteRetiredPhysicalTreeAsync();

    /// <summary>Retires a derived physical copy whose registry entry is disposable.</summary>
    Task DeleteDerivedPhysicalTreeAsync();

    /// <summary>
    /// Discards a derived physical copy that will never be used again - the
    /// destination of an undone resize. Marks its shards deleted exactly as
    /// <see cref="DeleteDerivedPhysicalTreeAsync"/> does, and schedules the same
    /// purge after <see cref="LatticeOptions.SoftDeleteDuration"/>, so a router
    /// that cached an alias to the copy keeps being refused rather than reading
    /// an empty tree. Unlike a deletion it records the copy as discarded, which
    /// makes it unrecoverable, and releases its write-ahead-log retention
    /// immediately: every leaf materialiser pin held against it is retired and
    /// its log is trimmed to its head. Without that, the copy's never-checkpointed
    /// pins hold its cursor floor for the whole soft-delete window, and the WAL GC
    /// reactivates its leaves to replay a log nothing will ever read (issue #3930).
    /// Idempotent; a retry re-applies the shard marks and re-releases the WAL.
    /// </summary>
    Task DiscardDerivedPhysicalTreeAsync();

    /// <summary>
    /// Reports whether the local physical copy is live, soft-deleted but still
    /// recoverable, or discarded, so the WAL GC can tell a retention floor that
    /// is merely behind from one held by a tree nobody can read. A pure read of
    /// in-memory state, interleaved so a probe never queues behind a purge.
    /// </summary>
    [Orleans.Concurrency.AlwaysInterleave]
    Task<PhysicalTreeRetention> GetPhysicalRetentionAsync();

    /// <summary>
    /// Reports whether the local physical copy is soft-deleted because a resize
    /// retired it (<see cref="DeleteRetiredPhysicalTreeAsync"/> or
    /// <see cref="DeleteDerivedPhysicalTreeAsync"/>) and is not yet purged or
    /// discarded. Such a deletion was issued by no caller, an undo can still
    /// recover it, and its purge is already scheduled, so the WAL GC reports the
    /// floor its pins hold as an expected hold rather than a terminal one. A pure
    /// read of in-memory state, interleaved so a probe never queues behind a purge.
    /// </summary>
    [Orleans.Concurrency.AlwaysInterleave]
    Task<bool> IsRetiredByResizeAsync();

    /// <summary>
    /// Reports whether this physical copy was ever discarded by
    /// <see cref="DiscardDerivedPhysicalTreeAsync"/> - the destination of an
    /// undone resize. Unlike <see cref="GetPhysicalRetentionAsync"/> the answer
    /// survives the copy's purge, because a discarded id is never reused. An
    /// atomic-write saga bound to the copy reads it when the copy refuses a
    /// terminal, to count that terminal as delivered - the copy's batch is
    /// discarded with it - rather than re-send it to the copy the tree resolves
    /// to now (issue #4474). A pure read of in-memory state, interleaved so a
    /// probe never queues behind a purge.
    /// </summary>
    [Orleans.Concurrency.AlwaysInterleave]
    Task<bool> IsDiscardedAsync();

    /// <summary>
    /// Discards this physical copy, as <see cref="DiscardDerivedPhysicalTreeAsync"/>
    /// does, when it is a resize's derived copy that was retired by a build
    /// predating the discard and that no resize can still recover - its logical
    /// tree's resize coordinator no longer names it. That is the undone resize
    /// destination issue #3930 left holding its WAL. Returns <see langword="true"/>
    /// when the copy is discarded (now or already), and <see langword="false"/>,
    /// changing nothing, for anything else: a live copy, one deleted by a caller
    /// who may recover it, a resize's own retired copy an undo can still recover,
    /// or a purged one. Called by the WAL GC so estates already in that state heal
    /// without an operator.
    /// </summary>
    Task<bool> DiscardIfAbandonedDerivedCopyAsync();

    /// <summary>Reports deletion or partially applied delegated deletion of the local physical copy, not the logical alias.</summary>
    Task<bool> IsPhysicalDeletedAsync();

    /// <summary>Recovers the retired or delegated local physical copy, including partially applied shard marks.</summary>
    Task RecoverPhysicalAsync();

    /// <summary>Purges the retired or delegated local copy; its logical owner manages the alias.</summary>
    Task PurgePhysicalAsync();

    /// <summary>Deletes a physical copy without events or a competing purge driver.</summary>
    Task DeleteDelegatedAsync();

    /// <summary>Reserves the logical lifecycle for an idempotent alias operation.</summary>
    Task BeginAliasChangeAsync(string operationId);

    /// <summary>
    /// Releases only the matching alias-operation reservation. Internal-origin
    /// control-plane callers only; an absent or different reservation is a no-op.
    /// Owning coordinators use this after completion or to abandon a persisted
    /// preparation while idle, never on a time-based lease expiry.
    /// </summary>
    Task EndAliasChangeAsync(string operationId);

    /// <summary>Rejects alias writes while logical deletion is pending or durable.</summary>
    [Orleans.Concurrency.AlwaysInterleave]
    Task EnsureAliasWritableAsync();

    /// <summary>
    /// Rejects an explicit alias change while an alias operation - an in-flight
    /// resize, shadow-cutover restore, restore revert, or schema remediation or
    /// migration - holds this tree's alias reservation
    /// (<see cref="BeginAliasChangeAsync"/>), exactly as <see cref="DeleteTreeAsync"/>
    /// honours it. The <see cref="InvalidOperationException"/> names the holder. The
    /// operations that hold the reservation publish through their own fenced
    /// cutovers, which never call this. A pure read, interleaved so a probe never
    /// queues behind a lifecycle verb.
    /// </summary>
    [Orleans.Concurrency.AlwaysInterleave]
    Task EnsureAliasUnreservedAsync();

    /// <summary>
    /// Returns <c>true</c> while logical deletion is pending or durable
    /// (whether or not the purge has completed). Physical retirement alone
    /// does not make the logical tree deleted, and a purged tree whose id has
    /// been registered again is a new, live tree, so it reads <c>false</c>.
    /// </summary>
    [Orleans.Concurrency.AlwaysInterleave]
    Task<bool> IsDeletedAsync();

    /// <summary>
    /// Returns <c>true</c> when this grain durably records a completed purge of
    /// the id - physical or logical - so the id's registry row was removed by
    /// that purge. A lazy, read-side registration must refuse such an id rather
    /// than recreate its row (issue #4219); only a deliberate create or write
    /// may register it again. A pure read of the state as last persisted, with
    /// no registry call, so it is safe to call from any resolve.
    /// </summary>
    [Orleans.Concurrency.AlwaysInterleave]
    Task<bool> HoldsCompletedPurgeAsync();

    /// <summary>
    /// Returns <c>true</c> while this grain durably records a deletion of the id
    /// that a write may not lift (issue #5458): a soft delete, a purge still
    /// walking, a completed purge whose registry removal is still owed, or a
    /// logical deletion whose purge has not completed. A completed, settled purge
    /// reads <c>false</c>: its registry row is gone, so a write registering the id
    /// again is the deliberate reuse of issue #3940. A purged shard asks this
    /// before it re-seeds, because a purge keeps the purged tree's own registry
    /// row until the last step of its tail. A pure read of the state as last
    /// persisted, with no grain call.
    /// </summary>
    [Orleans.Concurrency.AlwaysInterleave]
    Task<bool> HoldsDeletionAsync();

    /// <summary>
    /// Returns a read-only snapshot of the tree's soft-deletion lifecycle state -
    /// whether it is deleted, when, the recovery deadline derived from the
    /// configured soft-delete duration, whether a purge is in progress or has
    /// completed, and how many shards an in-flight purge has finished out of how
    /// many. A pure read with no side effects; unlike the mutating verbs it
    /// asserts no internal-origin marker, so a diagnostics facade may call it
    /// directly. A purged tree whose id has been registered again reads as live,
    /// so the snapshot never disagrees with the registry. Interleaved, and
    /// answered from the state as last persisted, so it never queues behind a
    /// purge's shard walk and never reports progress that a failed write could
    /// still roll back.
    /// </summary>
    [Orleans.Concurrency.AlwaysInterleave]
    Task<TreeDeletionSnapshot> GetDeletionStatusAsync();

    /// <summary>
    /// Recovers a soft-deleted tree, making it accessible again. Clears the
    /// <c>IsDeleted</c> flag on every shard stored under this id and unregisters
    /// the purge reminder.
    /// Throws <see cref="InvalidOperationException"/> if the tree has not been
    /// deleted, once its purge has started, or after the purge has completed
    /// (data is gone). A retry after a partial failure is safe - the per-shard
    /// unmark and re-seed are idempotent and the deletion record is cleared only
    /// after them - but a call after a successful recovery throws, because the
    /// tree is no longer deleted. On a purged tree whose id has been registered
    /// again it clears the stale deletion record and returns: there is nothing
    /// to restore, and the id already names a live tree.
    /// </summary>
    Task RecoverAsync();

    /// <summary>
    /// Accepts the recovery of a soft-deleted tree and returns before it is done
    /// (issue #6441). The recovery is recorded durably, then a grain timer unmarks
    /// and re-seeds every shard and clears the deletion record, retrying until it
    /// succeeds; the keepalive reminder resumes it after a deactivation. Poll
    /// <see cref="GetDeletionStatusAsync"/>: <c>RecoverInProgress</c> is set while
    /// it runs, and <c>IsDeleted</c> clears when it finishes. While it is in
    /// progress a purge is refused. An aliased tree's recovery rewrites one record
    /// and completes inside the call. Idempotent while the recovery is in
    /// progress. Throws <see cref="InvalidOperationException"/> as
    /// <see cref="RecoverAsync"/> does when the tree cannot be recovered.
    /// </summary>
    Task BeginRecoverAsync();

    /// <summary>
    /// Immediately triggers a full purge of a soft-deleted tree, bypassing the
    /// <see cref="LatticeOptions.SoftDeleteDuration"/> wait. Walks every shard
    /// stored under this id, clears all leaf and internal node state, and
    /// deactivates each grain.
    /// Throws <see cref="InvalidOperationException"/> if the tree has not been
    /// deleted, or if the purge has already completed.
    /// <para>
    /// The walk runs inside this one call, so it is bounded by the caller's
    /// response timeout: a tree whose shards take longer than that is left part
    /// purged when the call times out. The public purge goes through
    /// <see cref="BeginPurgeAsync"/> instead.
    /// </para>
    /// </summary>
    Task PurgeNowAsync();

    /// <summary>
    /// Accepts an immediate purge of a soft-deleted tree, bypassing the
    /// <see cref="LatticeOptions.SoftDeleteDuration"/> wait, and returns once the
    /// purge is durably recorded as in progress - without waiting for it. The
    /// shard walk is driven by a grain timer anchored by a keepalive reminder, so
    /// it is not bounded by any caller's response timeout and resumes from the
    /// last recorded shard after a deactivation; poll
    /// <see cref="GetDeletionStatusAsync"/> for its progress and completion. On an
    /// aliased tree it starts the pinned live copy's purge and completes the
    /// logical purge once that copy's has finished (issue #3941).
    /// Idempotent: a call while the purge is in progress re-arms nothing it does
    /// not need to, and a call after it completed returns without error while the
    /// id stays unregistered. On a purged tree whose id has been registered again
    /// it clears the stale record and throws as for any tree not deleted: the
    /// earlier purge's success is never reported against the new tree.
    /// Throws <see cref="InvalidOperationException"/> if the tree has not been
    /// deleted.
    /// </summary>
    Task BeginPurgeAsync();
}
