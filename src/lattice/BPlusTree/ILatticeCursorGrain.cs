
namespace Orleans.Lattice.BPlusTree;

/// <summary>
/// Stateful cursor / iterator coordinator. One grain activation per
/// open cursor, keyed by <c>{treeId}/{cursorId}</c>. Persists the scan spec
/// and last-yielded key after every page so a paused cursor survives silo
/// failovers and topology changes (shard splits). Resumption is transparent:
/// a new activation reads its persisted state and continues from the last
/// yielded key.
/// <para>
/// Ordering across resumptions is preserved because the continuation uses the
/// same <see cref="ILattice.KeysAsync"/> / <see cref="ILattice.EntriesAsync"/>
/// path bounded by the persisted last-yielded key - and those paths already
/// deliver strict global ordering under topology change.
/// </para>
/// <para>
/// Guarded: external callers must go through <see cref="ILattice"/>
/// (<c>OpenKeyCursorAsync</c>, <c>NextKeysAsync</c>, <c>CloseCursorAsync</c>,
/// etc.), which addresses the cursor grain on their behalf.
/// </para>
/// </summary>
[Alias(TypeAliases.ILatticeCursorGrain)]
internal interface ILatticeCursorGrain : IGrainWithStringKey
{
    /// <summary>
    /// Initializes the cursor with the given scan specification. Idempotent
    /// on the same <paramref name="spec"/> - a second open is a no-op and the
    /// cursor continues from its persisted progress. Throws
    /// <see cref="InvalidOperationException"/> if the cursor was opened with
    /// a different spec.
    /// </summary>
    /// <param name="treeId">The logical tree ID the cursor scans.</param>
    /// <param name="spec">The scan specification (range, direction, kind).</param>
    Task OpenAsync(string treeId, LatticeCursorSpec spec);

    /// <summary>
    /// Opens the cursor in zero-observable-writes snapshot mode against
    /// the captured <paramref name="coordinate"/>. Persists the
    /// coordinate alongside <paramref name="spec"/> so reactivations
    /// continue to serve the same tree-wide snapshot view, and
    /// (when an <see cref="IWalCursorRegistry"/> is registered with
    /// the silo) reports a WAL retention pin so the
    /// <see cref="ILatticeWalGc"/> does not trim the per-shard WAL
    /// prefixes the snapshot replays from.
    /// <para>
    /// Idempotent on the same <paramref name="spec"/> /
    /// <paramref name="coordinate"/> pair - a second open is a no-op.
    /// A mismatch throws <see cref="InvalidOperationException"/>; a
    /// caller wanting a different snapshot view must open a fresh
    /// cursor id.
    /// </para>
    /// </summary>
    /// <param name="treeId">The logical tree ID the cursor scans.</param>
    /// <param name="spec">The scan specification. Must have <see cref="LatticeCursorSpec.ZeroObservableWrites"/> set.</param>
    /// <param name="coordinate">Tree-wide snapshot coordinate captured at open time by the public surface.</param>
    Task OpenSnapshotAsync(string treeId, LatticeCursorSpec spec, LatticeSnapshotCoordinate coordinate);

    /// <summary>
    /// Opens the cursor in zero-observable-writes snapshot mode and captures the
    /// tree-wide coordinate itself (issue #6446). The capture - the frozen
    /// per-shard baselines behind <see cref="OpenSnapshotAsync"/> - is unbounded
    /// in the number of shards and can outlast one call's response timeout under
    /// load, so this call starts it in the background, waits a bounded time, and
    /// returns while it is still running. A page read issued before the capture
    /// completes waits a bounded time and then returns an empty page with
    /// <c>HasMore</c> set, so the caller's drain loop asks again; a capture fault
    /// is rethrown by this call when it lands within the wait, and otherwise by
    /// the next read.
    /// <para>
    /// Idempotent on the same <paramref name="treeId"/> / <paramref name="spec"/>
    /// pair: a second call joins the capture in flight, or is a no-op on an open
    /// cursor. A mismatch throws <see cref="InvalidOperationException"/>.
    /// </para>
    /// </summary>
    /// <param name="treeId">The logical tree ID the cursor scans.</param>
    /// <param name="spec">The scan specification. Must have <see cref="LatticeCursorSpec.ZeroObservableWrites"/> set.</param>
    /// <param name="gateToken">The caller's snapshot decision-gate token, re-established around the capture; <see langword="null"/> for none.</param>
    Task BeginSnapshotOpenAsync(string treeId, LatticeCursorSpec spec, Guid? gateToken);

    /// <summary>
    /// Returns the next page of up to <paramref name="pageSize"/> keys.
    /// Valid only when the cursor was opened with
    /// <see cref="LatticeCursorKind.Keys"/>; throws
    /// <see cref="InvalidOperationException"/> otherwise.
    /// </summary>
    Task<LatticeCursorKeysPage> NextKeysAsync(int pageSize);

    /// <summary>
    /// Returns the next page of up to <paramref name="pageSize"/> entries.
    /// Valid only when the cursor was opened with
    /// <see cref="LatticeCursorKind.Entries"/>; throws
    /// <see cref="InvalidOperationException"/> otherwise.
    /// </summary>
    Task<LatticeCursorEntriesPage> NextEntriesAsync(int pageSize);

    /// <summary>
    /// Returns the next page of up to <paramref name="pageSize"/> raw entries,
    /// each carrying the complete last-writer-wins envelope (hybrid-logical-clock
    /// timestamp, tombstone flag, expiry, origin cluster id, and version vector)
    /// via <see cref="LwwEntry"/>. Valid only on a zero-observable-writes
    /// snapshot cursor opened with <see cref="LatticeCursorKind.Entries"/> (the
    /// metadata is only well-defined against the pinned point-in-time cut);
    /// throws <see cref="InvalidOperationException"/> otherwise. This is the
    /// metadata-complete companion of <see cref="NextEntriesAsync"/> consumed by
    /// the backup capture engine.
    /// </summary>
    Task<LatticeCursorRawEntriesPage> NextRawEntriesAsync(int pageSize);

    /// <summary>
    /// As <see cref="NextRawEntriesAsync"/>, but resumes the drain strictly after
    /// <paramref name="resumeAfterKey"/> (in scan order) instead of after the
    /// cursor's own persisted progress, or from the start of the range when it is
    /// <see langword="null"/>. The caller passes the
    /// <see cref="LatticeCursorRawEntriesPage.ContinuationKey"/> of the last page
    /// it actually received, so a page read whose response was lost (a timeout
    /// after the cursor had already advanced) can be retried without skipping or
    /// duplicating entries. A cursor that reported exhaustion to a response the
    /// caller never received is reopened for the retry.
    /// </summary>
    /// <param name="resumeAfterKey">The continuation key of the last received page, or <see langword="null"/> before the first.</param>
    /// <param name="pageSize">The maximum number of raw entries to return.</param>
    Task<LatticeCursorRawEntriesPage> NextRawEntriesAfterAsync(string? resumeAfterKey, int pageSize);

    /// <summary>
    /// Returns the tree-wide snapshot coordinate this cursor was opened against.
    /// Valid only on a zero-observable-writes snapshot cursor; throws
    /// <see cref="InvalidOperationException"/> otherwise. The backup capture
    /// engine maps these per-shard WAL offsets and registry HLC into the
    /// manifest's consistency cut.
    /// </summary>
    Task<LatticeSnapshotCoordinate> GetSnapshotCoordinateAsync();

    /// <summary>
    /// As <see cref="GetSnapshotCoordinateAsync"/>, but while a coordinate
    /// capture started by <see cref="BeginSnapshotOpenAsync"/> is still running
    /// after a bounded wait it returns <see langword="null"/> so the caller
    /// polls (issue #6446); <see cref="GetSnapshotCoordinateAsync"/> throws
    /// <see cref="InvalidOperationException"/> in that state.
    /// </summary>
    Task<LatticeSnapshotCoordinate?> TryGetSnapshotCoordinateAsync();

    /// <summary>
    /// Releases the in-memory snapshot leaves of a zero-observable-writes
    /// snapshot cursor. With <paramref name="persist"/> set every per-shard
    /// frozen baseline is first made durable (and the cursor records that, so
    /// its close deletes the rows), so a later page reloads the identical view
    /// from the durable store: the cursor stays open and readable while holding
    /// nothing in memory. Without it the caller asserts it has finished reading
    /// and is about to close the cursor. A no-op for a legacy coordinate with no
    /// baseline token; throws <see cref="InvalidOperationException"/> on a cursor
    /// that is not a snapshot cursor.
    /// </summary>
    /// <param name="persist">Whether to make the baselines durable before releasing them.</param>
    Task EvictSnapshotLeavesAsync(bool persist);

    /// <summary>
    /// Makes durable the frozen baselines of one bounded slice of a
    /// zero-observable-writes snapshot cursor's shards: those at positions
    /// <paramref name="start"/> to <paramref name="start"/> +
    /// <paramref name="maxShards"/> - 1 in ascending shard-index order. Lets a
    /// caller flush a wide tree in several calls, each bounded in duration,
    /// ahead of <see cref="EvictSnapshotLeavesAsync"/> with persist set, which
    /// then finds every leaf already durable (issue #6378). Leaves the cursor's
    /// own persisted marker untouched: only the evict call records it, once
    /// every shard is durable. A no-op for a legacy coordinate with no baseline
    /// token; throws <see cref="InvalidOperationException"/> on a cursor that is
    /// not a snapshot cursor.
    /// </summary>
    /// <param name="start">Zero-based position of the first shard in the slice.</param>
    /// <param name="maxShards">Maximum number of shards to flush; must be positive.</param>
    /// <returns>The total number of shards in the snapshot (zero for a legacy coordinate).</returns>
    Task<int> PersistSnapshotBaselineSliceAsync(int start, int maxShards);

    /// <summary>
    /// Keeps a parked snapshot cursor alive while it waits to be read: slides the
    /// leak-guard TTL of every durable per-shard baseline
    /// (<see cref="LatticeOptions.SnapshotBaselineTtl"/>) and the cursor's own
    /// idle TTL (<see cref="LatticeOptions.CursorIdleTtl"/>). A no-op for a
    /// baseline that was never made durable.
    /// </summary>
    Task TouchSnapshotAsync();

    /// <summary>
    /// Deletes up to <paramref name="maxToDelete"/> keys from the cursor's
    /// range and returns the resulting progress. Valid only when the cursor
    /// was opened with <see cref="LatticeCursorKind.DeleteRange"/>; throws
    /// <see cref="InvalidOperationException"/> otherwise.
    /// </summary>
    Task<LatticeCursorDeleteProgress> DeleteRangeStepAsync(int maxToDelete);

    /// <summary>
    /// Closes the cursor, clears its persisted state, and requests
    /// deactivation. Idempotent - calling on an already-closed cursor is a
    /// no-op.
    /// </summary>
    Task CloseAsync();

    /// <summary>
    /// Returns <c>true</c> while the cursor is open and able to yield more
    /// data (or idempotently accept further step calls).
    /// </summary>
    Task<bool> IsOpenAsync();
}
