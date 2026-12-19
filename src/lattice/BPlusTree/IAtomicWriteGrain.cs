namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Saga coordinator for atomic multi-key writes. One grain activation
/// per in-flight batch, keyed by <c>{treeId}/{operationId}</c>. Stages the
/// whole batch as prepared writes readers cannot see, then records a single
/// commit or abort decision in the tree's transaction registry and broadcasts
/// the matching terminal to every participating shard.
/// <para>
/// An abort issues no per-key rollback writes: the recorded decision and the
/// abort terminals discard the prepared writes, so every key keeps its
/// pre-saga value. Crash recovery is reminder-driven: on reactivation the
/// grain consults its persisted <see cref="State.AtomicWriteState.Phase"/>
/// and resumes.
/// </para>
/// <para>
/// Readers never observe a partial batch: the staged writes stay hidden until
/// the commit decision is recorded.
/// </para>
/// </summary>
[Alias(TypeAliases.IAtomicWriteGrain)]
internal interface IAtomicWriteGrain : IGrainWithStringKey
{
    /// <summary>
    /// Starts (or resumes) the atomic write saga for <paramref name="entries"/>
    /// against the tree identified by <paramref name="treeId"/>. Returns when
    /// the batch has been committed. After the saga has recorded its abort
    /// decision following a failed step, throws an
    /// <see cref="InvalidOperationException"/> carrying the original failure's
    /// message.
    /// </summary>
    /// <param name="treeId">Logical tree ID to write into.</param>
    /// <param name="entries">Key-value pairs to commit atomically. Must not contain duplicate keys.</param>
    /// <param name="entryDeletes">
    /// Optional per-entry delete (tombstone) channel aligned 1:1 with
    /// <paramref name="entries"/>: <c>entryDeletes[i]</c> is <see langword="true"/>
    /// when <c>entries[i]</c> is a retraction delete that rides the atomic batch
    /// as a tombstone rather than an upsert (its value buffer is ignored), or
    /// <see langword="false"/> for a value upsert. The whole argument is
    /// <see langword="null"/> when every entry is an upsert.
    /// </param>
    Task ExecuteAsync(string treeId, List<KeyValuePair<string, byte[]>> entries, List<bool>? entryDeletes = null);

    /// <summary>
    /// Starts (or resumes) a <em>guarded</em> atomic write saga: the batch is
    /// committed all-or-nothing only if every key's pre-saga value satisfies
    /// <paramref name="predicate"/>. The predicate is evaluated once, during
    /// the prepare phase, against each key's captured pre-saga snapshot; a key
    /// with no live pre-saga value counts as a non-match. When any key fails
    /// the saga transitions to <see cref="AtomicWritePhase.PreconditionFailed"/>
    /// and commits nothing. Returns the terminal outcome rather than throwing
    /// on a precondition miss. Re-attach (same operationId) returns the
    /// memoized outcome without re-evaluating the predicate.
    /// </summary>
    /// <param name="treeId">Logical tree ID to write into.</param>
    /// <param name="entries">Key-value pairs to commit atomically. Must not contain duplicate keys.</param>
    /// <param name="predicate">Server-side predicate IR evaluated against each key's pre-saga value.</param>
    Task<AtomicWriteOutcome> ExecuteGuardedAsync(
        string treeId,
        List<KeyValuePair<string, byte[]>> entries,
        LatticePredicateNode predicate);

    /// <summary>
    /// Returns <c>true</c> when the saga has finished (either all writes
    /// committed or compensation completed) or has not been started.
    /// </summary>
    Task<bool> IsCompleteAsync();

    /// <summary>
    /// Prepare-and-pause entry point for a cross-tree atomic write. Runs the
    /// same prepare + execute staging as <see cref="ExecuteGuardedAsync"/>
    /// (capturing pre-saga values and evaluating <paramref name="predicate"/> if
    /// supplied, and staging every write into the leaf pending buckets hidden
    /// from readers), then - instead of recording the per-tree terminal
    /// decision - registers the per-tree registry to delegate this saga's txid
    /// to the coordinator identified by <paramref name="coordinatorKey"/> and
    /// <b>pauses</b>. The saga stays paused until the coordinator calls
    /// <see cref="FinalizeAsync"/>.
    /// <para>
    /// Returns the participant's vote:
    /// <see cref="CrossTreePrepareVote.Prepared"/> when staging succeeded,
    /// <see cref="CrossTreePrepareVote.PreconditionFailed"/> when the guard
    /// failed (nothing staged, sub-saga terminal), or
    /// <see cref="CrossTreePrepareVote.Failed"/> when staging hit a genuine
    /// error (sub-saga self-compensated and is terminal-failed).
    /// </para>
    /// </summary>
    /// <param name="treeId">Logical tree ID to write into.</param>
    /// <param name="entries">Key-value pairs to commit atomically. Must not contain duplicate keys.</param>
    /// <param name="predicate">Optional server-side guard IR evaluated against each key's pre-saga value.</param>
    /// <param name="coordinatorKey">Key of the <see cref="ILatticeCrossTreeTxGrain"/> that owns the global decision.</param>
    /// <param name="participants">
    /// The full, canonical (ordinal-sorted) participant tree-id set of the
    /// enclosing cross-tree atomic write. Persisted on the sub-saga and stamped
    /// onto every per-shard terminal record (<see cref="WalRecord.CrossTreeParticipants"/>)
    /// so the receiver-side cross-tree visibility barrier can scope its wait set.
    /// </param>
    /// <param name="entryDeltas">
    /// Optional per-entry author-delta carry aligned 1:1 with
    /// <paramref name="entries"/>: <c>entryDeltas[i]</c> is the opaque,
    /// Orleans-serialised typed CRDT delta to stamp onto the per-key emit for
    /// <c>entries[i]</c> (overriding the saga-wide delta carry), or
    /// <see langword="null"/> for a plain last-writer-wins value write. The
    /// whole argument is <see langword="null"/> when no entry carries a delta
    /// (every <c>Set</c> / <c>SetWhere</c> batch). Captured once on the first
    /// prepare and persisted so a reminder-driven replay reuses the bytes
    /// verbatim without re-minting.
    /// </param>
    /// <param name="entryDeletes">
    /// Optional per-entry delete (tombstone) channel aligned 1:1 with
    /// <paramref name="entries"/>: <c>entryDeletes[i]</c> is <see langword="true"/>
    /// when <c>entries[i]</c> is a retraction delete that rides the atomic batch
    /// as a tombstone rather than an upsert (its value buffer is ignored), or
    /// <see langword="false"/> for a value upsert. The whole argument is
    /// <see langword="null"/> when every entry is an upsert.
    /// </param>
    Task<CrossTreePrepareVote> PrepareForCoordinatorAsync(
        string treeId,
        List<KeyValuePair<string, byte[]>> entries,
        LatticePredicateNode? predicate,
        string coordinatorKey,
        IReadOnlyList<string> participants,
        List<byte[]?>? entryDeltas = null,
        List<bool>? entryDeletes = null);

    /// <summary>
    /// Finalizes a sub-saga previously paused by
    /// <see cref="PrepareForCoordinatorAsync"/>. When <paramref name="commit"/>
    /// is <c>true</c> the saga records the per-tree commit decision and fans out
    /// the per-leaf commit terminals (making the staged writes visible); when
    /// <c>false</c> it records the abort decision and fans out the abort
    /// terminals (dropping the staged buckets, restoring the pre-saga view).
    /// Idempotent - safe to call repeatedly after a coordinator crash. A no-op
    /// when the sub-saga is already terminal or was never prepared.
    /// </summary>
    /// <param name="commit"><c>true</c> to commit the staged writes; <c>false</c> to abort them.</param>
    Task FinalizeAsync(bool commit);

    /// <summary>
    /// Records the cross-tree write's decision stamps on this sub-saga's
    /// cross-tree membership in its tree's transaction registry (issue #4684),
    /// before the coordinator finalizes it, so every terminal and snapshot
    /// export row of the sub-saga can carry them. Idempotent; a no-op for a
    /// sub-saga that has no transaction id.
    /// </summary>
    Task RecordCrossTreeDecisionStampsAsync(
        IReadOnlyDictionary<string, long> stamps, IReadOnlyDictionary<string, long>? sequences = null);
}
