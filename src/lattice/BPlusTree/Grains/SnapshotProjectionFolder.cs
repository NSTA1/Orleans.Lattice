using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Transient, in-memory fold of a write-ahead-log slice into a committed
/// key/value projection, shared by the two paths that need a CRDT-correct
/// replay outside the live leaf's mutable <c>Cache</c>:
/// <list type="number">
/// <item><description>
/// <see cref="SnapshotLeafGrain"/>'s legacy from-zero replay (the
/// <c>token == Empty</c> back-compat path).
/// </description></item>
/// <item><description>
/// the per-leaf capture-time tail fold that builds a
/// <see cref="Orleans.Lattice.BPlusTree.State.SnapshotShardBaseline"/> over
/// <c>(leaf_frontier, capturedHead]</c>.
/// </description></item>
/// </list>
/// Extracting one implementation keeps the two paths from diverging on the
/// subtle bits: LWW merge, the per-saga pending buckets, the CRDT typed-delta
/// terminal fold (which is <b>not</b> idempotent, so each record must be
/// applied exactly once), and range-tombstone application.
/// <para>
/// The folder is deliberately <b>ownership-agnostic</b>. The shared WAL
/// partition carries records for every shard and leaf, and the two callers
/// resolve "does this record belong here" differently (the snapshot leaf by
/// the pinned map's virtual-slot owner; the live leaf by its
/// <c>ShouldApplyDuringReplay</c> shard-stamp / key-range / map filter). Each
/// caller therefore pre-filters and only hands owned records to
/// <see cref="Apply"/>; the folder never second-guesses ownership.
/// </para>
/// <para>
/// Saga terminals (<see cref="MutationKind.TxCommit"/> /
/// <see cref="MutationKind.TxAbort"/>) and
/// <see cref="MutationKind.DeleteRange"/> must be deferred to a second pass
/// after every partition's per-key Set/Delete/prepare records have been
/// absorbed - see <see cref="IsDeferredKind"/>. Driving that two-pass split
/// is the caller's responsibility; the folder exposes the classifier and
/// applies whatever it is given.
/// </para>
/// </summary>
internal sealed partial class SnapshotProjectionFolder(
    string treeId,
    CrdtShapeRegistry crdtShapes,
    ILatticeEnvelopeCodec? envelopeCodec = null,
    string? shapeTreeId = null,
    string? localOriginClusterId = null)
{
    // Issue #5524: the tree's own resolved origin. A row folded from a record
    // stamped with it - or seeded from a baseline row that kept the stamp - stores
    // a null origin, as a live own write does (LatticeRowOrigin).
    private readonly string? _localOrigin = localOriginClusterId;

    // Issue #5300: a derived physical copy (resize, restore, bootstrap hold or
    // remediation destination) folds with the shape registered for the logical
    // tree it backs, not under its own physical id.
    private readonly string _shapeTreeId = string.IsNullOrEmpty(shapeTreeId) ? treeId : shapeTreeId;
    private readonly SortedDictionary<string, LwwValue<byte[]>> _entries = new(StringComparer.Ordinal);
    private readonly Dictionary<Guid, Dictionary<string, LwwValue<byte[]>>> _pendingTx = new();
    private readonly OpenBatchesByKey _batchesByKey = new();
    private readonly Dictionary<Guid, Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)>> _pendingTxDeltas = new();

    // Prepares whose stamp the folded leaf gave out itself, the only ones a delete's stamp
    // can be compared with (issue #7006).
    private readonly HashSet<(Guid TxId, string Key)> _stampedHere = [];

    // Where the others lie, for the log position to decide.
    private readonly Dictionary<(Guid TxId, string Key), CarriedPrepareRecord> _carriedPrepares = [];

    // What is known only from another shard's records, as on the live leaf (issue #7052).
    private readonly HashSet<string> _rowsOfOtherShards = new(StringComparer.Ordinal);
    private readonly HashSet<(Guid TxId, string Key)> _preparesOfOtherShards = [];

    /// <summary>This shard's own prepares among <see cref="_preparesOfOtherShards"/>: another one has told their end first. What they leave is this shard's row all the same.</summary>
    private readonly HashSet<(Guid TxId, string Key)> _ownPreparesToldByOthers = [];

    /// <summary>As on the live leaf: prepares that another shard's record has ended already.</summary>
    private readonly HashSet<(Guid TxId, string Key)> _endedByOtherShards = [];

    /// <summary>The shard of the leaf that is folded, or <see langword="null"/> to take every record for its own.</summary>
    public int? Shard { get; init; }

    // Sagas whose terminal this fold applied (issue #4485): the orphan-guard
    // input when the still-pending buckets are resolved against a capture's
    // decision snapshot.
    private readonly HashSet<Guid> _terminalApplied = [];

    // Per-key durable merge-mode discriminator, mirroring the live leaf cache's
    // _mergeModes map: only CRDT keys are present (a plain last-writer-wins
    // fold removes the key), so an absent key materialises a null discriminator
    // and the capture path falls back to the declared tree mode.
    private readonly Dictionary<string, LatticeMergeMode> _modes = new(StringComparer.Ordinal);

    /// <summary>
    /// The folded committed projection, sorted by key. Live values and
    /// tombstones; tombstones are retained so the caller's scan-time filter
    /// decides visibility, exactly as the leaf-snapshot blob convention does.
    /// Exposed (not copied) so the snapshot leaf can serve range scans
    /// directly off it.
    /// </summary>
    public SortedDictionary<string, LwwValue<byte[]>> Entries => _entries;

    /// <summary>Number of sagas still pending (prepared, terminal not yet folded).</summary>
    public int PendingSagaCount => _pendingTx.Count;

    /// <summary>
    /// Returns <see langword="true"/> for the mutation kinds a two-pass
    /// replay must defer to pass 2 (saga terminals and range deletes).
    /// </summary>
    public static bool IsDeferredKind(MutationKind kind) =>
        kind is MutationKind.TxCommit or MutationKind.TxAbort or MutationKind.DeleteRange;

    /// <summary>
    /// Seeds a committed row directly into the projection, merging under LWW
    /// against any existing value. Used to pre-load a leaf's frozen cache
    /// baseline before the tail fold. The optional <paramref name="mergeMode"/>
    /// carries the durable per-key merge-mode discriminator through from the
    /// seed row so a materialised baseline (or a raw-entry scan served off the
    /// fold) stays mode-faithful.
    /// </summary>
    public void SeedRow(string key, LwwValue<byte[]> value, LatticeMergeMode? mergeMode = null)
    {
        if (!string.IsNullOrEmpty(value.OriginClusterId)
            && LatticeRowOrigin.FromRecord(value.OriginClusterId, _localOrigin) is null)
        {
            value = value with { OriginClusterId = null };
        }

        // An older build can have stored a delete with the expiry of what it deleted. What a batch adds after it would expire with that.
        if (value.IsTombstone)
            value = value with { ExpiresAtTicks = 0 };
        MergeIntoEntries(key, value);
        if (mergeMode is { } mode)
        {
            RecordMode(key, mode);
        }
    }

    private Dictionary<string, HybridLogicalClock> _deletesUnderRows = [];
    private HybridLogicalClock _deletesUnknownUpTo;
    private int? _seededFromShard;

    // The newest copy each CRDT row contains, as on the live leaf (issue #7036).
    private readonly Dictionary<string, HybridLogicalClock> _copiesUnderRows = new(StringComparer.Ordinal);

    /// <summary>The copies the seeded rows contain.</summary>
    public void SeedCopies(Dictionary<string, HybridLogicalClock>? copies)
    {
        foreach (var (key, stamp) in copies ?? [])
            NoteCopyUnder(key, stamp);
    }

    private void NoteCopyUnder(string key)
    {
        if (GetMode(key) is not null || !_entries.TryGetValue(key, out var row) || row.IsTombstone)
            return;
        _copiesUnderRows[key] = row.Timestamp;
        NoteUnplacedChange(key, row.Timestamp);
        NotePlainValueUnder(key);
    }

    /// <summary>
    /// As on the live leaf, call before any copy is joined with the row. Later changes name the stamp of the plain value the row began with, and that is no delete that
    /// had removed the row.
    /// </summary>
    private void NotePlainValueUnder(string key)
    {
        if (_entries.TryGetValue(key, out var row) && HasReplacedWhatIsOlder(key, row) && !(_deletesUnderRows.TryGetValue(key, out var held) && held >= row.Timestamp))
            _deletesUnderRows[key] = row.Timestamp;
    }

    private void NoteCopyUnder(string key, HybridLogicalClock stamp)
    {
        if (!_copiesUnderRows.TryGetValue(key, out var held) || held < stamp)
            _copiesUnderRows[key] = stamp;
    }

    private bool IsOlderThanCopyUnder(in LatticeMutation copy) =>
        copy.JoinedAs is LatticeMergeMode.LwwRegister && _copiesUnderRows.TryGetValue(copy.Key, out var newest) && copy.Timestamp < newest
        && GetMode(copy.Key) is not null && _entries.TryGetValue(copy.Key, out var row) && !row.IsTombstone;

    // As on the live leaf (issue #7082, see BPlusLeafGrain.LateChanges).
    private readonly Dictionary<string, (HybridLogicalClock Delete, LwwValue<byte[]> Row, LatticeMergeMode? Kind)> _rowsBeforeLateChanges = new(StringComparer.Ordinal);
    private readonly Dictionary<string, HybridLogicalClock> _unplacedChanges = new(StringComparer.Ordinal);

    /// <summary>Whether a delete is old enough for its tombstones to have been cleaned up. Not needed by a fold that reads the log from its start.</summary>
    public Func<HybridLogicalClock, bool>? MayHaveBeenCleanedUp { get; init; }

    /// <summary>What the leaf did not know of the seeded rows. Call after the last <see cref="SeedRow"/>.</summary>
    public void SeedUnplacedChanges(Dictionary<string, HybridLogicalClock>? changes)
    {
        foreach (var (key, stamp) in changes ?? [])
            NoteUnplacedChange(key, stamp);
    }

    private void NoteUnplacedChange(string key, HybridLogicalClock stamp)
    {
        if (!_unplacedChanges.TryGetValue(key, out var held) || held < stamp)
            _unplacedChanges[key] = stamp;
    }

    private void AddChange(in LatticeMutation change)
    {
        var key = change.Key;
        var before = _entries.GetValueOrDefault(key);
        var kind = GetMode(key);
        var earlier = _rowsBeforeLateChanges.TryGetValue(key, out var noted) ? noted : ((HybridLogicalClock Delete, LwwValue<byte[]> Row, LatticeMergeMode? Kind)?)null;
        MergeIntoEntries(key, BuildFoldedCrdtSet(change));
        if (!before.IsTombstone && before.ExpiresAtTicks > _entries[key].ExpiresAtTicks)
            _entries[key] = _entries[key] with { ExpiresAtTicks = before.ExpiresAtTicks };
        RecordMode(key, change.Mode);

        var isOthers = LatticeRowOrigin.FromRecord(change.OriginClusterId, _localOrigin) is not null || IsOtherShards(change);
        if (isOthers || !BPlusLeafGrain.SaysWhatWasDeleted(change))
            NoteUnplacedChange(key, change.Timestamp);
        if (!isOthers && _deletesUnderRows.TryGetValue(key, out var delete) && !(change.BuildsOnDelete >= delete) && !HoldsUntoldCopy(key, before))
            _rowsBeforeLateChanges[key] = earlier?.Delete == delete ? earlier.Value : (delete, before, kind);
    }

    private bool IsNewerCrdtRow(string key, HybridLogicalClock delete, out LwwValue<byte[]> row) =>
        _entries.TryGetValue(key, out row) && !row.IsTombstone && row.Timestamp >= delete && GetMode(key) is not null;

    private bool HidesLateChange(string key, HybridLogicalClock delete) =>
        !(_deletesUnderRows.TryGetValue(key, out var known) && known >= delete) && IsNewerCrdtRow(key, delete, out var row)
        && string.IsNullOrEmpty(row.OriginClusterId) && !row.IsMigrated && !_copiedRows.Contains(key) && !HoldsUntoldCopy(key, row) && !_rowsOfOtherShards.Contains(key)
        && !(_unplacedChanges.TryGetValue(key, out var unplaced) && unplaced >= delete);

    /// <summary>A change that names no delete says <see cref="HybridLogicalClock.Zero"/>: nothing had been deleted then, so nothing is hidden.</summary>
    private bool HidesLateChangeInAnyOrder(string key, HybridLogicalClock delete) =>
        delete != HybridLogicalClock.Zero && HidesLateChange(key, delete) && MayHaveBeenCleanedUp?.Invoke(delete) != true;

    private bool IsOpenDeleteOf(string key) => _pendingTx.Values.Any(prepared => prepared.TryGetValue(key, out var value) && value.IsTombstone);

    private bool HoldsWholeValueOf(Guid batch, string key) =>
        _pendingTx.GetValueOrDefault(batch)?.TryGetValue(key, out var staged) == true && !staged.IsTombstone && !_preparedChanges.Contains((batch, key));

    private void RemoveRow(string key)
    {
        _rowsBelowOpenDeletes.Remove(key);
        _entries.Remove(key);
        _modes.Remove(key);
        _rowsBeforeLateChanges.Remove(key);
        _unplacedChanges.Remove(key);
    }

    private void StoreDelete(in LatticeMutation delete, string key, in LwwValue<byte[]> tombstone)
    {
        var isSingle = delete.EndExclusiveKey is null;
        var isOwn = BPlusLeafGrain.IsOwnDeleteWithScope(delete) && string.IsNullOrEmpty(tombstone.OriginClusterId) && !IsOtherShards(delete);
        if (isOwn && isSingle && _rowsBeforeLateChanges.TryGetValue(key, out var before) && before.Delete == delete.Timestamp)
        {
            RemoveRow(key);
            _entries[key] = before.Row.Timestamp == default ? tombstone : before.Row;
            if (before.Kind is { } kind && before.Row is { IsTombstone: false } && before.Row.Timestamp != default)
                RecordMode(key, kind);
            return;
        }

        if (isOwn && (isSingle ? HidesLateChange(key, delete.Timestamp) : HidesLateChangeInAnyOrder(key, delete.Timestamp)))
        {
            RemoveRow(key);
        }
        else if (IsNewerCrdtRow(key, delete.Timestamp, out var row) && row.Timestamp > delete.Timestamp)
        {
            // The row stays, and what kind of value it is.
            if (isOwn && row.Timestamp > _deletesUnknownUpTo && !(_deletesUnderRows.TryGetValue(key, out var known) && known >= delete.Timestamp))
                _deletesUnderRows[key] = delete.Timestamp;
            return;
        }

        MergeIntoEntries(key, tombstone);
        _modes.Remove(key);
    }

    // As on the live leaf (issue #7162): the rows that an open batch's delete removes although their stamp is newer.
    private Dictionary<string, RowBelowOpenDelete> _rowsBelowOpenDeletes = [];

    /// <summary>The seeded rows that an open delete removes. Call after the last <see cref="SeedRow"/>.</summary>
    public void SeedRowsBelowOpenDeletes(Dictionary<string, RowBelowOpenDelete>? rows) => _rowsBelowOpenDeletes = rows is null ? [] : new(rows);

    /// <summary>As on the live leaf (issue #7175): such a value goes above a row that holds only what was prepared before it.</summary>
    private bool IsMarkedPlainValue(Guid txId, string key) =>
        !ReplicatesToOthers && _stampedHere.Contains((txId, key)) && _pendingTxDeltas.GetValueOrDefault(txId)?.ContainsKey(key) != true;

    private RowBelowOpenDelete? OpenDeleteAbove(string key, in LwwValue<byte[]> change, bool isOtherShards, HybridLogicalClock? named = null)
    {
        List<HybridLogicalClock> later = [];
        foreach (var (txId, prepared) in _pendingTx)
        {
            if (prepared.TryGetValue(key, out var delete) && BPlusLeafGrain.IsBeforeBatchDelete(named, change, delete)
                && (delete.IsTombstone || (IsMarkedPlainValue(txId, key) && !IsBelowDeleteInRow(key, delete.Timestamp)))
                && (isOtherShards || !_preparesOfOtherShards.Contains((txId, key))))
                later.Add(delete.Timestamp);
        }

        return RowBelowOpenDelete.After(
            later, _entries.GetValueOrDefault(key), _rowsBelowOpenDeletes.TryGetValue(key, out var known) ? known : null, change.Timestamp);
    }

    /// <summary>As on the live leaf: for a row with a batch's change that was logged under a new stamp.</summary>
    private RowBelowOpenDelete? OpenDeleteAboveLogged(in LatticeMutation logged) =>
        (logged.IsBackstop || logged.KnowsDeletes) && _pendingTx.TryGetValue(logged.TransactionId, out var prepared)
        && prepared.TryGetValue(logged.Key, out var change) && !change.IsTombstone
        && (logged.IsBackstop || logged.JoinedAs is null or LatticeMergeMode.LwwRegister || _pendingTxDeltas.GetValueOrDefault(logged.TransactionId)?.ContainsKey(logged.Key) == true)
        && OpenDeleteAbove(logged.Key, change, _preparesOfOtherShards.Contains((logged.TransactionId, logged.Key)), NamedBy(logged.TransactionId, logged.Key)) is { } above
        && !(logged.BuildsOnDelete >= above.Delete)
            ? above
            : null;

    /// <summary>As on the live leaf: for a batch's plain value that goes above a newer row.</summary>
    private RowBelowOpenDelete? LaterOpenAbove(string key, HybridLogicalClock preparedAt)
    {
        HybridLogicalClock? oldest = null;
        foreach (var (txId, others) in _pendingTx)
        {
            if (others.TryGetValue(key, out var open) && open.Timestamp > preparedAt && (open.IsTombstone || IsMarkedPlainValue(txId, key)) && !(oldest <= open.Timestamp))
                oldest = open.Timestamp;
        }

        return oldest is { } above ? new(above, preparedAt) : null;
    }

    private bool HoldsOnlyWhatIsBelow(string key, HybridLogicalClock delete) =>
        _rowsBelowOpenDeletes.TryGetValue(key, out var below) && below.Delete <= delete;

    /// <summary>As on the live leaf. A value that a newer delete or value under the row has removed does not.</summary>
    private bool GoesAboveRow(Guid txId, string key, in LwwValue<byte[]> prepared) =>
        HoldsOnlyWhatIsBelow(key, prepared.Timestamp)
        && (prepared.IsTombstone || (!ReplicatesToOthers && _stampedHere.Contains((txId, key)) && !IsBelowDeleteInRow(key, prepared.Timestamp)));

    /// <summary>As on the live leaf, whether the tree is replicated. The caller says it, as only it can ask for the kind that the tree declares.</summary>
    internal bool ReplicatesToOthers { get; init; }

    /// <summary>The kind the tree declares, as the live leaf has it. The caller says it, for the same reason.</summary>
    internal LatticeMergeMode? DeclaredKind { get; init; }

    // As on the live leaf: the prepared values that do not say BatchValueOrder.ByPrepares.
    private readonly Dictionary<(Guid Batch, string Key), BatchValueOrder?> _valuesNotByPrepares = [];

    /// <summary>As on the live leaf: by which order the value counts that <paramref name="batch"/> has prepared for <paramref name="key"/>.</summary>
    internal BatchValueOrder OrderOfValue(Guid batch, string key) => BatchValueOrders.Of(
        _pendingTx.GetValueOrDefault(batch)?.ContainsKey(key) != true ? null
            : _valuesNotByPrepares.TryGetValue((batch, key), out var said) ? said : BatchValueOrder.ByPrepares,
        DeclaredKind);

    private bool IsBelowDeleteInRow(string key, HybridLogicalClock stamp) =>
        (_deletesUnderRows.TryGetValue(key, out var under) && under >= stamp)
        || (_entries.TryGetValue(key, out var row) && row.IsTombstone && row.Timestamp >= stamp);

    /// <summary>The seeded rows the leaf had only from another shard's records.</summary>
    public void SeedRowsOfOtherShards(string[]? keys) => _rowsOfOtherShards.UnionWith(keys ?? []);

    /// <summary>
    /// What the leaf, of shard <paramref name="shard"/>, knew of the deletes under the seeded rows. Call after the last
    /// <see cref="SeedRow"/>; <see langword="null"/> from a leaf of an older build, which knew none.
    /// </summary>
    public void SeedDeletes(Dictionary<string, HybridLogicalClock>? underRows, HybridLogicalClock? unknownUpTo, int? shard)
    {
        _seededFromShard = shard;
        _deletesUnderRows = underRows is null ? [] : new(underRows);
        _deletesUnknownUpTo = unknownUpTo ?? _entries.Values.Select(static row => row.Timestamp).DefaultIfEmpty().Max();
    }

    /// <summary>
    /// Returns the folded per-key merge-mode discriminator for
    /// <paramref name="key"/>, or <see langword="null"/> when the key is a plain
    /// last-writer-wins row. Consumed by the snapshot-leaf raw-entry scan so a
    /// backup capture reads each key's true merge mode.
    /// </summary>
    public LatticeMergeMode? GetMode(string key) =>
        _modes.TryGetValue(key, out var mode) ? mode : null;

    // Records (CRDT) or clears (LWW) the per-key merge-mode discriminator,
    // keeping parity with the live leaf cache: a LwwRegister fold removes the
    // key so the row materialises a null discriminator.
    private void RecordMode(string key, LatticeMergeMode mode)
    {
        if (mode == LatticeMergeMode.LwwRegister)
        {
            _modes.Remove(key);
        }
        else
        {
            _modes[key] = mode;
        }
    }

    /// <summary>
    /// Seeds a prepared (but not yet terminal) saga mutation into the pending
    /// buckets, identical to absorbing a prepared Set/Delete from the WAL.
    /// Used to pre-load a leaf's frozen pending-tx state before the tail fold
    /// so a terminal in the tail resolves against the real prepared mutation.
    /// </summary>
    public void SeedPending(Guid txId, string key, LwwValue<byte[]> value, byte[]? delta, LatticeMergeMode mode, bool stampedHere = false, CarriedPrepareRecord? carried = null, BatchValueOrder? valueOrder = null)
    {
        AddPreparedMutation(txId, key, value, delta, mode, stampedHere, valueOrder);
        // A delete that it named has ended before. Every other that is still open here was not known to it.
        if (delta is not null)
            _valuesUnderPrepares[(txId, key)] = HybridLogicalClock.Zero;
        if (carried is { } at)
            NoteCarriedPrepare(txId, key, at);
    }

    private void NoteCarriedPrepare(Guid txId, string key, in CarriedPrepareRecord at)
    {
        var known = _carriedPrepares.TryGetValue((txId, key), out var other) ? other.Or(at, Shard ?? at.Shard) : at;
        _carriedPrepares[(txId, key)] = known;
        // The old leaf's own record of it says nothing about the one that was handed on.
        if (Shard is null || known.Shard == Shard)
            _stampedHere.Remove((txId, key));
    }

    /// <summary>
    /// Folds one already-ownership-filtered WAL mutation into the projection.
    /// Mirrors the live leaf's <c>ILeafProjection.Apply</c> kind dispatch but
    /// stores into this folder's own dictionaries. Unknown kinds are dropped
    /// (forward-compat), matching the snapshot-leaf replay.
    /// </summary>
    /// <param name="mutation">The record.</param>
    /// <param name="partition">The log partition it was read from.</param>
    /// <param name="offset">Its offset there, or -1 if that is not known.</param>
    public void Apply(in LatticeMutation mutation, int partition = 0, long offset = -1)
    {
        if (RowsLoggedByOlderSilos.Is(mutation) && !HoldsWholeValueOf(mutation.TransactionId, mutation.Key))
        {
            // As on the live leaf.
            if (!IsOtherShards(mutation) && _entries.TryGetValue(mutation.Key, out var older) && !older.IsTombstone && older.Timestamp < mutation.Timestamp && !IsOpenDeleteOf(mutation.Key))
                RemoveRow(mutation.Key);
            Apply(RowsLoggedByOlderSilos.AsLoggedNow(mutation), partition, offset);
            return;
        }

        if (IsToldOnceMore(mutation))
            return;
        ReplaceRowOfTwoShards(mutation);
        var isAnotherShards = _rowsOfOtherShards.Contains(mutation.Key);
        _wasACopy = false;
        if (mutation.Kind is MutationKind.Set or MutationKind.Delete)
            NoteWhoseRecord(mutation);
        var isRow = mutation is { Kind: MutationKind.Set, IsPrepared: false };
        var isOver = OtherShardsCopies.HadLost(mutation) || (isRow && mutation.Delta is null && (IsOverOwnRow(mutation) || IsUnderNewerDelete(mutation)));
        var isCopy = _wasACopy || LeavesACopy(mutation);
        // A change counts a plain value that was copied here as one that has replaced all that is older. Not one of another shard that came late: its stamp
        // can be above the change's, and the change goes on top of it all the same.
        var isOwn = isRow && !isCopy && !isOver;
        if (isOwn && !isAnotherShards)
            _copiedRows.Remove(mutation.Key);
        LwwValue<byte[]>? before = isRow && isCopy && OtherShardsCopies.IsToldChange(mutation) && _entries.TryGetValue(mutation.Key, out var found) ? found : null;
        ApplyKind(mutation);
        if (isOwn)
            _copiedRows.Remove(mutation.Key);
        // Not before: a copy is judged by the row it finds. A change that was passed over leaves the row what it was.
        if (isRow && isCopy && !isOver && !(before is { } had && IsUntouched(mutation.Key, had)))
            _copiedRows.Add(mutation.Key);
        if (isCopy && !isOver && (mutation.Kind == MutationKind.Delete || mutation.IsTombstone))
            _copiedDeletes[mutation.Key] = mutation.Timestamp;
        if (offset >= 0 && CarriedPrepareRecord.Is(mutation with { OriginClusterId = LatticeRowOrigin.FromRecord(mutation.OriginClusterId, _localOrigin) }))
            NoteCarriedPrepare(mutation.TransactionId, mutation.Key, new(mutation.ShardIndex, partition, offset));
    }

    // The stamp alone does not say it: a row that is dropped can leave a tombstone with its own stamp.
    private bool IsUntouched(string key, in LwwValue<byte[]> row) => _entries.TryGetValue(key, out var now) && now.Timestamp == row.Timestamp && now.IsTombstone == row.IsTombstone && now.Value.AsSpan().SequenceEqual(row.Value);

    private bool LeavesACopy(in LatticeMutation record) => OtherShardsCopies.IsCopy(record)
        ? OtherShardsCopies.LeavesACopy(record, IsOtherShards(record), _entries.TryGetValue(record.Key, out var found), IsStillACopy(record.Key, found), found.Timestamp)
        : record is { Kind: MutationKind.Set or MutationKind.Delete, IsPrepared: false, IsMigrated: true };

    // The rows whose newest record is a copy. The folded row itself does not say so.
    private readonly HashSet<string> _copiedRows = new(StringComparer.Ordinal);

    // The stamps of the single deletes that were copied. A tombstone with another stamp was not.
    private readonly Dictionary<string, HybridLogicalClock> _copiedDeletes = new(StringComparer.Ordinal);

    private bool IsStillACopy(string key, in LwwValue<byte[]> row) =>
        row.IsMigrated || row.Timestamp == default
        || (row.IsTombstone ? _copiedDeletes.TryGetValue(key, out var at) && at == row.Timestamp : _copiedRows.Contains(key));

    private void ApplyKind(in LatticeMutation mutation)
    {
        var read = RowBeforeRecord(mutation);

        switch (mutation.Kind)
        {
            case MutationKind.Set:
                var isToldByAnother = IsOwnChangeToldByAnotherShard(mutation);
                if (IsRemovedChangeReadAgain(mutation))
                {
                }
                else if (mutation.IsPrepared)
                {
                    AddPreparedMutation(mutation.TransactionId, mutation.Key, BuildLww(mutation, isTombstone: mutation.IsTombstone) with { IsMigrated = mutation.IsMigrated }, mutation.Delta, mutation.ChangeKind,
                        !mutation.IsMigrated && (mutation.PrepareStampOriginal || (mutation is { Delta: not null, ChangeKind: not LatticeMergeMode.LwwRegister } && LatticeRowOrigin.FromRecord(mutation.OriginClusterId, _localOrigin) is null)), mutation.ValueOrder);
                    if (mutation is { BuildsOnDelete: { } named, Delta: not null })
                        _valuesUnderPrepares[(mutation.TransactionId, mutation.Key)] = named;
                }
                else if (isToldByAnother)
                {
                    _preparesOfOtherShards.Add((mutation.TransactionId, mutation.Key));
                    _ownPreparesToldByOthers.Add((mutation.TransactionId, mutation.Key));
                }
                else if (mutation.Delta is null && (IsOverOwnRow(mutation) || IsUnderNewerDelete(mutation)))
                {
                    // Its key stays what it was: the record is not in the row.
                }
                else if ((mutation.Delta is not null && mutation.Mode != LatticeMergeMode.LwwRegister
                    || mutation.JoinedAs is { } loggedAs && (loggedAs != LatticeMergeMode.LwwRegister || GetMode(mutation.Key) is not null))
                    && (IsOlderThanCopyUnder(mutation) || WasDeletedSince(mutation)))
                {
                }
                else if (mutation.Mode != LatticeMergeMode.LwwRegister && mutation.Delta is not null)
                {
                    DropWhatWasDeletedUnder(mutation);
                    AddChange(mutation);
                }
                else if ((mutation.JoinedAs is LatticeMergeMode.LwwRegister ? GetMode(mutation.Key) : mutation.JoinedAs) is { } joinedAs)
                {
                    if (BPlusLeafGrain.IsPlainWrite(mutation))
                        CancelChangesReplacedBy(mutation);
                    if (_entries.TryGetValue(mutation.Key, out var older) && AddsNothingTo(BuildLww(mutation, isTombstone: false), older))
                        DropExpired(mutation.Key, older);
                    // A leaf that has opened need not know that the plain value under the change replaced a counter. The batch's prepare names it.
                    DropWhatWasDeletedUnder(mutation is { IsBackstop: true, BuildsOnDelete: null } ? mutation with { BuildsOnDelete = NamedBy(mutation.TransactionId, mutation.Key) } : mutation);
                    if (IsRowWithoutWhatWasAdded(mutation, joinedAs))
                        RemoveRow(mutation.Key);
                    var below = OpenDeleteAboveLogged(mutation);
                    NoteCopyReplacedBy(mutation);
                    var isJoined = TryBuildJoined(mutation, joinedAs, out var copied);
                    if (below is null && _rowsBelowOpenDeletes.TryGetValue(mutation.Key, out var known)
                        && copied.Value is { } value && _entries.TryGetValue(mutation.Key, out var had) && value.AsSpan().SequenceEqual(had.Value))
                        below = known;
                    MergeIntoEntries(mutation.Key, copied);
                    if (!BPlusLeafGrain.SaysWhatWasDeleted(mutation))
                        NoteUnplacedChange(mutation.Key, mutation.Timestamp);
                    if (below is { } note)
                        _rowsBelowOpenDeletes[mutation.Key] = note;
                    if (isJoined)
                        RecordMode(mutation.Key, joinedAs);
                    else if (ReferenceEquals(_entries[mutation.Key].Value, copied.Value))
                        _modes.Remove(mutation.Key);
                }
                else if (mutation is not { IsTombstone: false, JoinedAs: null } || mutation.DeleteScope?.Covers(mutation, mutation.Key) != false)
                {
                    if (BPlusLeafGrain.IsPlainWrite(mutation))
                        CancelChangesReplacedBy(mutation);
                    // A plain value that a division has moved names what it had replaced. The ends of those batches are applied after it.
                    if (mutation is { IsTombstone: false, BuildsOnDelete: not null })
                        DropWhatWasDeletedUnder(mutation);
                    NoteCopyReplacedBy(mutation);
                    if (BPlusLeafGrain.IsPlainRowLeftByCommit(mutation) && !IsOtherShards(mutation) && DeclaredKind is null && _entries.TryGetValue(mutation.Key, out var tied) && !tied.IsTombstone && tied.Timestamp == mutation.Timestamp)
                        RemoveRow(mutation.Key);
                    var isPeersWholeState = IsPeersWholeState(mutation);
                    if (isPeersWholeState && _entries.TryGetValue(mutation.Key, out var deleted) && (deleted.IsTombstone || HasReplacedWhatIsOlder(mutation.Key, deleted)))
                        _deletesUnderRows[mutation.Key] = deleted.Timestamp;
                    StorePlainValue(mutation.Key, BuildLww(mutation, isTombstone: mutation.IsTombstone));
                    if (isPeersWholeState && _entries[mutation.Key] is { IsTombstone: false } sum && sum.Timestamp == mutation.Timestamp)
                        RecordMode(mutation.Key, mutation.Mode);
                    if (mutation is { IsBackstop: true, IsTombstone: false, JoinedAs: null } && OrderOfValue(mutation.TransactionId, mutation.Key) == BatchValueOrder.ByPrepares)
                        CancelChangesBeforeBatchDelete(mutation.Key, BuildLww(mutation, isTombstone: false), IsOtherShards(mutation), mutation.DeleteScope?.OpenBatches);
                }

                // The row has the change of this batch. Its end can stand behind another batch's value that replaces it, or behind a delete that does not know when the change came here. A leaf that has divided or
                // opened during a move can log it without a word on deletes, but what this shard has added is in its row all the same.
                if (mutation.JoinedAs is { } and not LatticeMergeMode.LwwRegister && (mutation.IsBackstop || (mutation.IsRowLeftByCommit && !IsOtherShards(mutation))) && (mutation.KnowsDeletes || !IsOtherShards(mutation)) && !isToldByAnother
                    && _pendingTxDeltas.GetValueOrDefault(mutation.TransactionId)?.Remove(mutation.Key) == true)
                {
                    _pendingTx.GetValueOrDefault(mutation.TransactionId)?.Remove(mutation.Key);
                    _batchesByKey.Remove(mutation.Key, mutation.TransactionId);
                }

                break;
            case MutationKind.Delete:
                if (mutation.IsPrepared && !IsChangeStillOwn(mutation))
                    AddPreparedMutation(mutation.TransactionId, mutation.Key, BuildLww(mutation, isTombstone: true) with { IsMigrated = mutation.IsMigrated }, stampedHere: mutation.PrepareStampOriginal && !mutation.IsMigrated);
                else if (!mutation.IsPrepared && mutation.DeleteScope?.Covers(mutation, mutation.Key) != false)
                {
                    if (!IsOverOwnRow(mutation))
                    {
                        NoteCopyReplacedBy(mutation);
                        StoreDelete(mutation, mutation.Key, BuildLww(mutation, isTombstone: true));
                        if (mutation.DeleteScope is null && !(_silentDeletes.TryGetValue(mutation.Key, out var silent) && silent > mutation.Timestamp))
                            _silentDeletes[mutation.Key] = mutation.Timestamp;
                    }

                    CancelPreparesSettledBefore(mutation);
                    if (mutation.IsBackstop)
                        CancelChangesBeforeBatchDelete(mutation.Key, BuildLww(mutation, isTombstone: true), IsOtherShards(mutation), mutation.DeleteScope?.OpenBatches);
                }
                break;
            case MutationKind.DeleteRange:
                ApplyDeleteRange(mutation);
                break;
            case MutationKind.TxCommit:
                CancelChangesReplacedAfterEnd(mutation);
                if (mutation.TakesWholeValues)
                    TakeChangesAsWholeValues(mutation.TransactionId);
                EndToldReplacements(mutation.TransactionId);
                ApplyTxCommit(mutation.TransactionId);
                break;
            case MutationKind.TxAbort:
                ApplyTxAbort(mutation.TransactionId);
                break;
            case MutationKind.Tombstone:
                ApplyTombstoneReap(mutation);
                break;
            default:
                break;
        }

        NoteRowRead(mutation, read);
        NoteToldByCopy(mutation);
    }

    /// <summary>
    /// Materialises the folded projection into the canonical byte-row list
    /// (including tombstones) for persistence into a
    /// <see cref="Orleans.Lattice.BPlusTree.State.SnapshotShardBaseline"/>.
    /// </summary>
    public List<LeafSnapshotRow> Materialize()
    {
        var rows = new List<LeafSnapshotRow>(_entries.Count);
        foreach (var (key, value) in _entries)
        {
            rows.Add(new LeafSnapshotRow(key, value, GetMode(key)));
        }
        return rows;
    }

    private LwwValue<byte[]> BuildLww(in LatticeMutation mutation, bool isTombstone) => new()
    {
        Value = isTombstone ? null : mutation.Value,
        Timestamp = mutation.Timestamp,
        IsTombstone = isTombstone,
        ExpiresAtTicks = isTombstone ? 0 : mutation.ExpiresAtTicks,
        OriginClusterId = LatticeRowOrigin.FromRecord(mutation.OriginClusterId, _localOrigin),
        VectorClock = mutation.VectorClock,
    };

    /// <summary>
    /// Folds a non-prepared, CRDT-mode Set record onto the current visible
    /// state for its key. A direct CRDT-delta WAL record is delta-only - the
    /// producer never materialises the post-merge state into
    /// <see cref="LatticeMutation.Value"/> and the canonical encoder strips the
    /// slot, so a replay observes <c>Value == null</c> with the typed delta in
    /// <see cref="LatticeMutation.Delta"/> and the convergence rule in
    /// <see cref="LatticeMutation.Mode"/>. Installing that null verbatim (the
    /// plain-LWW path) would drop the key's accumulated CRDT state entirely;
    /// instead fold the delta into the prior post-fold bytes exactly as the
    /// live leaf's <c>ApplySet</c> does. Folds compose incrementally across
    /// successive deltas for the same key because each fold reads the prior
    /// folded state back out of <see cref="_entries"/> and the caller applies
    /// records in WAL offset order.
    /// </summary>
    private LwwValue<byte[]> BuildFoldedCrdtSet(in LatticeMutation mutation)
    {
        var folded = FoldPreparedCrdtDelta(mutation.Key, mutation.Delta!, mutation.Mode);
        return new()
        {
            Value = folded,
            // As on the live leaf (issue #7036): an older change that is new to the row counts.
            Timestamp = _entries.TryGetValue(mutation.Key, out var row) && row is { IsTombstone: false, Value: { } bytes }
                && row.Timestamp >= mutation.Timestamp && !folded.AsSpan().SequenceEqual(bytes)
                    ? row.Timestamp with { Counter = row.Timestamp.Counter + 1 }
                    : mutation.Timestamp,
            IsTombstone = false,
            ExpiresAtTicks = mutation.ExpiresAtTicks,
            OriginClusterId = LatticeRowOrigin.FromRecord(mutation.OriginClusterId, _localOrigin),
            VectorClock = mutation.VectorClock,
        };
    }

    private byte[] StripForFold(byte[] bytes) =>
        envelopeCodec is not null and not NullLatticeEnvelopeCodec && envelopeCodec.IsActive(treeId)
            ? envelopeCodec.StripForFold(bytes)
            : bytes;

    /// <summary>Stores a plain value or a tombstone. A newer CRDT row that it loses to stays one.</summary>
    private void StorePlainValue(string key, LwwValue<byte[]> value)
    {
        MergeIntoEntries(key, value);
        if (_entries[key].Timestamp == value.Timestamp)
            _modes.Remove(key);
    }

    /// <summary>The delete or plain value that each open change of a batch names.</summary>
    private readonly Dictionary<(Guid TxId, string Key), HybridLogicalClock> _valuesUnderPrepares = [];

    /// <summary>As on the live leaf (issue #7172).</summary>
    private void TakeBatchValueItWasMadeOn(string key, HybridLogicalClock named)
    {
        foreach (var batch in _batchesByKey.Of(key) ?? [])
        {
            if (_pendingTx.GetValueOrDefault(batch)?.TryGetValue(key, out var value) == true && !value.IsTombstone && value.Timestamp == named
                && _pendingTxDeltas.GetValueOrDefault(batch)?.ContainsKey(key) != true)
            {
                // As when the batch ends: the row is no copy, also if the prepare was passed on.
                StorePlainValue(key, value with { IsMigrated = false });
                return;
            }
        }
    }

    /// <summary>As on the live leaf (issue #7021): what a change was not added to is gone before it.</summary>
    private void DropWhatWasDeletedUnder(in LatticeMutation change)
    {
        if (IsOtherShards(change) && OtherShardsCopies.IsToldPlainValue(change))
        {
            // As on the live leaf: it replaces what is older.
            if (_entries.TryGetValue(change.Key, out var older) && !older.IsTombstone && older.Timestamp < change.Timestamp && GetMode(change.Key) is not null)
                RemoveRow(change.Key);
            return;
        }

        if (change.BuildsOnDelete is { } named)
            TakeBatchValueItWasMadeOn(change.Key, named);
        var hasRow = _entries.TryGetValue(change.Key, out var row);
        if (change.BuildsOnDelete is { } delete)
        {
            if (!change.IsMerge && !IsOtherShards(change) && HidesLateChangeInAnyOrder(change.Key, delete))
            {
                RemoveRow(change.Key);
                _entries[change.Key] = LwwValue<byte[]>.Tombstone(delete);
            }
            // As on the live leaf: the copied plain value that names itself is the whole value.
            else if (change.Timestamp == delete && hasRow && row is { IsTombstone: false } && row.Timestamp == delete && change.Value is { } whole && GetMode(change.Key) is not null)
            {
                if (!whole.AsSpan().SequenceEqual(row.Value))
                    RemoveRow(change.Key);
            }
            // As on the live leaf: a row that had expired when the change was made.
            else if (hasRow && row.Timestamp == delete && change.ExpiresAtTicks == 0 && CountsAsDeleted(row, change.Timestamp))
                DropExpired(change.Key, row);
            else if (hasRow && !IsThatRow(change, row) && (row.Timestamp < delete || (!row.IsTombstone && row.Timestamp == delete && GetMode(change.Key) is not null
                && !HoldsUntoldCopy(change.Key, row) && !(_deletesUnderRows.TryGetValue(change.Key, out var own) && own == delete))))
                MergeIntoEntries(change.Key, LwwValue<byte[]>.Tombstone(BPlusLeafGrain.StampToDropAt(change, delete, row)) with { IsMigrated = row.IsMigrated });
        }
        else if (row.IsTombstone)
            delete = row.Timestamp;
        else
            return;

        if (!_deletesUnderRows.TryGetValue(change.Key, out var held) || held < delete)
            _deletesUnderRows[change.Key] = delete;
    }

    /// <summary>As on the live leaf.</summary>
    private bool CountsAsDeleted(in LwwValue<byte[]> row, HybridLogicalClock preparedAt) => DeclaredKind is null && BPlusLeafGrain.HadExpired(row, preparedAt);

    private bool AddsNothingTo(in LwwValue<byte[]> newer, in LwwValue<byte[]> older) => DeclaredKind is null && BPlusLeafGrain.HadExpiredBefore(older, newer);

    private void DropExpired(string key, in LwwValue<byte[]> row)
    {
        RemoveRow(key);
        _rowParts.Remove(key);
        _entries[key] = LwwValue<byte[]>.Tombstone(row.Timestamp) with { IsMigrated = row.IsMigrated };
        if (!_deletesUnderRows.TryGetValue(key, out var held) || held < row.Timestamp)
            _deletesUnderRows[key] = row.Timestamp;
    }

    /// <summary>Whether <paramref name="copy"/> is the <paramref name="row"/> once more. The delete it names is then the plain value that the row began with, and removes nothing.</summary>
    private static bool IsThatRow(in LatticeMutation copy, in LwwValue<byte[]> row) =>
        copy.IsMerge && copy.Timestamp == row.Timestamp && !row.IsTombstone && copy.Value is { } sent && sent.AsSpan().SequenceEqual(row.Value);

    /// <summary>As on the live leaf (issue #7169).</summary>
    private bool HasReplacedWhatIsOlder(string key, in LwwValue<byte[]> row) =>
        !row.IsTombstone && !row.IsMigrated && !_copiedRows.Contains(key) && GetMode(key) is null
        && !(row.Timestamp <= _deletesUnknownUpTo && row.OriginClusterId is { Length: > 0 } && DeclaredKind is not (null or LatticeMergeMode.LwwRegister));

    /// <summary>As on the live leaf: another cluster's whole state, joined with the row, has replaced nothing.</summary>
    private bool IsPeersWholeState(in LatticeMutation write) =>
        write is { Kind: MutationKind.Set, Mode: not LatticeMergeMode.LwwRegister, IsPrepared: false, IsBackstop: false, IsMerge: false, IsTombstone: false, Delta: null, JoinedAs: null }
        && LatticeRowOrigin.FromRecord(write.OriginClusterId, _localOrigin) is not null;

    /// <summary>As on the live leaf: the rows can hold a change already, or its deletion.</summary>
    private bool WasDeletedSince(in LatticeMutation change)
    {
        if (_seededFromShard is { } shard && change.ShardIndex != shard)
            return _entries.TryGetValue(change.Key, out var copied) && !copied.IsTombstone && copied.Timestamp > change.Timestamp;

        if (_entries.TryGetValue(change.Key, out var plain) && plain.Timestamp > change.Timestamp && HasReplacedWhatIsOlder(change.Key, plain))
            return true;
        if (change is { ExpiresAtTicks: not 0, IsTombstone: false } && AddsNothingTo(plain, new() { Timestamp = change.Timestamp, ExpiresAtTicks = change.ExpiresAtTicks }))
            return true;

        if (_deletesUnderRows.TryGetValue(change.Key, out var delete))
            return BPlusLeafGrain.IsRemovedBy(change, delete);

        return change.Timestamp <= _deletesUnknownUpTo
            && _entries.TryGetValue(change.Key, out var row) && !row.IsTombstone && row.Timestamp > change.Timestamp;
    }

    /// <summary>As on the live leaf: the copy that came back is the whole row, and the row here has what the other shard added since on what this shard held before.</summary>
    private bool IsRowWithoutWhatWasAdded(in LatticeMutation copy, LatticeMergeMode kind) =>
        DeclaredKind is null && copy is { Kind: MutationKind.Set, IsTombstone: false, Value: { } sent } && _changedByOtherShards.TryGetValue(copy.Key, out var changedAt) && changedAt == copy.Timestamp
        && OtherShardsCopies.IsCopy(copy) && !IsOtherShards(copy)
        && _entries.TryGetValue(copy.Key, out var row) && row is { IsTombstone: false, Value: { } held } && row.Timestamp == copy.Timestamp
        && Joined(new() { Value = sent }, held, kind) is { } both && !both.AsSpan().SequenceEqual(Joined(new() { Value = sent }, sent, kind));

    /// <summary>As on the live leaf (issue #7038): the copied value is joined with what the row holds.</summary>
    private bool TryBuildJoined(in LatticeMutation mutation, LatticeMergeMode mode, out LwwValue<byte[]> copied)
    {
        copied = BuildLww(mutation, isTombstone: false);
        if (mutation.KnowsDeletes)
        {
            _copiesUnderRows.Remove(mutation.Key);
            NotePlainValueUnder(mutation.Key);
        }
        else
        {
            NoteCopyUnder(mutation.Key);
            if (mutation.JoinedAs is LatticeMergeMode.LwwRegister)
                NoteCopyUnder(mutation.Key, mutation.Timestamp);
        }

        if (!_entries.TryGetValue(mutation.Key, out var row) || row is not { IsTombstone: false, Value: { } held })
            return true;

        var shape = crdtShapes.TryGet(_shapeTreeId, mode)
            ?? throw new InvalidOperationException($"No CrdtShape is registered for tree '{_shapeTreeId}' at mode '{mode}'.");
        byte[] joined;
        try
        {
            var state = shape.DeserializeState(StripForFold(held));
            shape.MergeStates(state, shape.DeserializeState(StripForFold(mutation.Value!)));
            joined = shape.SerializeState(state);
        }
        catch (Exception)
        {
            // As on the leaf: one of the two is no such CRDT value, and the newer is kept (issue #7080).
            return false;
        }

        copied = copied with
        {
            Value = joined,
            Timestamp = row.Timestamp >= mutation.Timestamp && !joined.AsSpan().SequenceEqual(held)
                ? row.Timestamp with { Counter = row.Timestamp.Counter + 1 }
                : mutation.Timestamp,
            ExpiresAtTicks = mutation is { IsBackstop: true, ExpiresAtTicks: 0 } && BPlusLeafGrain.BringsExpiredBack(row, mutation.Timestamp, DeclaredKind is not null) ? 0 : Math.Max(copied.ExpiresAtTicks, row.ExpiresAtTicks),
        };
        return true;
    }

    private void MergeIntoEntries(string key, LwwValue<byte[]> incoming)
    {
        if (_entries.TryGetValue(key, out var existing))
        {
            var merged = LwwValue<byte[]>.Merge(existing, incoming);
            if (merged.Timestamp != existing.Timestamp || merged.IsTombstone != existing.IsTombstone)
            {
                _rowsBeforeLateChanges.Remove(key);
                if (merged.IsTombstone)
                    _unplacedChanges.Remove(key);
            }

            if (existing.Timestamp < incoming.Timestamp)
                _rowsBelowOpenDeletes.Remove(key);
            _entries[key] = merged;
        }
        else
        {
            _entries[key] = incoming;
        }
    }

    private void AddPreparedMutation(Guid txId, string key, LwwValue<byte[]> incoming, byte[]? delta = null, LatticeMergeMode mode = LatticeMergeMode.LwwRegister, bool stampedHere = false, BatchValueOrder? valueOrder = null)
    {
        if (valueOrder != BatchValueOrder.ByPrepares && !incoming.IsTombstone && (delta is null || mode == LatticeMergeMode.LwwRegister))
            _valuesNotByPrepares[(txId, key)] = valueOrder;
        else
            _valuesNotByPrepares.Remove((txId, key));
        if (stampedHere)
            _stampedHere.Add((txId, key));
        if (!_pendingTx.TryGetValue(txId, out var bucket))
        {
            bucket = new Dictionary<string, LwwValue<byte[]>>(StringComparer.Ordinal);
            _pendingTx[txId] = bucket;
        }
        if (!bucket.ContainsKey(key))
            _batchesByKey.Add(key, txId);
        bucket[key] = incoming;

        if (delta is not null && mode != LatticeMergeMode.LwwRegister)
        {
            if (!_pendingTxDeltas.TryGetValue(txId, out var deltaBucket))
            {
                deltaBucket = new Dictionary<string, (byte[], LatticeMergeMode)>(StringComparer.Ordinal);
                _pendingTxDeltas[txId] = deltaBucket;
            }
            deltaBucket[key] = (delta, mode);
            _preparedChanges.Add((txId, key));
        }
    }

    /// <summary>
    /// A leaf that opens hands on the batches it has carried out with their prepares, and the log has the same prepare once more then. If a delete or a write has removed the change since the first time, it stays removed. A batch that
    /// prepares it anew has a newer stamp.
    /// </summary>
    private bool IsRemovedChangeReadAgain(in LatticeMutation prepare) =>
        prepare is { IsPrepared: true, Delta: not null } && _preparedChanges.Contains((prepare.TransactionId, prepare.Key))
        && _pendingTxDeltas.GetValueOrDefault(prepare.TransactionId)?.ContainsKey(prepare.Key) != true
        && _pendingTx.GetValueOrDefault(prepare.TransactionId)?.TryGetValue(prepare.Key, out var known) == true && known.Timestamp == prepare.Timestamp;

    /// <summary>
    /// A change that a later delete has removed is passed on as a delete. Read after the change itself, it says that nothing is left of that: with both, the batch's end would delete
    /// what was written since (issue #7131). Whether it is another shard's, and says nothing of the change that was prepared here.
    /// </summary>
    private bool IsChangeStillOwn(in LatticeMutation passedOn)
    {
        if (_pendingTxDeltas.GetValueOrDefault(passedOn.TransactionId) is not { } changes || !changes.ContainsKey(passedOn.Key))
            return false;
        if (IsOtherShards(passedOn) && !_preparesOfOtherShards.Contains((passedOn.TransactionId, passedOn.Key)))
            return true;
        changes.Remove(passedOn.Key);
        return false;
    }

    private bool IsOtherShards(in LatticeMutation record) => Shard is { } shard && record.ShardIndex != shard;

    private readonly Dictionary<string, HybridLogicalClock> _changedByOtherShards = new(StringComparer.Ordinal);

    // The changes of batches that this shard has: an end brought them here, or a page has them, which this shard logged after it knew the prepare.
    private readonly HashSet<(Guid Batch, string Key)> _toldHere = [];

    /// <summary>
    /// Whether another shard says of a batch's change what the end of the batch has brought to this shard already. The row has it, or something that has replaced it since: added once more it would lie on top
    /// of that (issue #7131).
    /// </summary>
    private bool IsToldOnceMore(in LatticeMutation record)
    {
        if (!OtherShardsCopies.IsToldChange(record))
            return false;
        if (IsOtherShards(record))
        {
            return _toldHere.Contains((record.TransactionId, record.Key))
                // Its prepare is here, and the change is gone: a delete or value after it has removed that.
                || (_preparedChanges.Contains((record.TransactionId, record.Key)) && !_preparesOfOtherShards.Contains((record.TransactionId, record.Key))
                    && _pendingTx.GetValueOrDefault(record.TransactionId)?.ContainsKey(record.Key) == true && _pendingTxDeltas.GetValueOrDefault(record.TransactionId)?.ContainsKey(record.Key) != true);
        }

        _toldHere.Add((record.TransactionId, record.Key));
        return false;
    }

    // The rows here that hold what two shards have logged, neither as a copy of the other's, with the newest stamp of what was added.
    private readonly Dictionary<string, HybridLogicalClock> _rowsOfTwoShards = new(StringComparer.Ordinal);
    private readonly Dictionary<string, int> _shardsOfRows = new(StringComparer.Ordinal);

    /// <summary>
    /// Call before a record is applied. While a key is on its way here, the log has rows of former owners, and what ends bring to this shard, and no leaf ever held them together. The page that
    /// this shard logs has all of it that counts if it names nothing as open and is newer (issue #7131).
    /// </summary>
    private void ReplaceRowOfTwoShards(in LatticeMutation record)
    {
        if (record is not { Kind: MutationKind.Set, IsPrepared: false } || Shard is null)
            return;
        var key = record.Key;
        if (OtherShardsCopies.IsCopy(record))
        {
            if (!IsOtherShards(record) && _rowsOfTwoShards.Remove(key, out var newest) && record is { KnowsDeletes: true, DeleteScope: { WhatStays: null, OpenBatches: null or { Length: 0 } } } && record.Timestamp > newest)
                RemoveRow(key);
            if (!IsOtherShards(record))
                _shardsOfRows.Remove(key);
            else
                _shardsOfRows[key] = record.ShardIndex;
            return;
        }

        if (_rowsOfOtherShards.Contains(key) && _shardsOfRows.TryGetValue(key, out var shard) && shard != record.ShardIndex && record.JoinedAs is not (null or LatticeMergeMode.LwwRegister))
            _rowsOfTwoShards[key] = _rowsOfTwoShards.TryGetValue(key, out var known) && known > record.Timestamp ? known : record.Timestamp;
        if (IsOtherShards(record))
            _shardsOfRows[key] = record.ShardIndex;
    }

    /// <summary>As on the live leaf: what the end of a batch brought to another shard, for a change that was prepared here.</summary>
    private bool IsOwnChangeToldByAnotherShard(in LatticeMutation record) =>
        record is { IsBackstop: true, IsTombstone: false, JoinedAs: { } kind } && kind != LatticeMergeMode.LwwRegister && IsOtherShards(record)
        && _pendingTxDeltas.GetValueOrDefault(record.TransactionId)?.ContainsKey(record.Key) == true && !_preparesOfOtherShards.Contains((record.TransactionId, record.Key))
        && HasOpenReplacementSince(record.Key, record.BuildsOnDelete.GetValueOrDefault());

    /// <summary>Whether a batch that is open here has prepared a delete or a plain value of the key, or a change that a value has emptied since, after <paramref name="stamp"/>.</summary>
    private bool HasOpenReplacementSince(string key, HybridLogicalClock stamp) =>
        _batchesByKey.Of(key)?.Exists(batch => _pendingTxDeltas.GetValueOrDefault(batch)?.ContainsKey(key) != true
            && _pendingTx.GetValueOrDefault(batch)?.TryGetValue(key, out var prepared) == true && prepared.Timestamp > stamp) == true;

    private void NoteWhoseRecord(in LatticeMutation record)
    {
        var (batch, key) = (record.TransactionId, record.Key);
        if (IsOtherShards(record))
        {
            // It is held back, and leaves the row as it is.
            if (IsOwnChangeToldByAnotherShard(record))
                return;
            if (!record.IsPrepared && _pendingTx.GetValueOrDefault(batch)?.ContainsKey(key) == true)
                _endedByOtherShards.Add((batch, key));
            if (record.IsPrepared && _pendingTx.GetValueOrDefault(batch)?.ContainsKey(key) != true)
                _preparesOfOtherShards.Add((batch, key));
            else if (!record.IsPrepared && !_entries.ContainsKey(key))
                _rowsOfOtherShards.Add(key);
            else if (record is { Kind: MutationKind.Set, IsPrepared: false })
            {
                if ((record.Delta is not null || record.JoinedAs is not null) && !OtherShardsCopies.IsCopy(record) && !_rowsOfOtherShards.Contains(key))
                    _changedByOtherShards[key] = record.Timestamp;
                KeepOwnRowApart(record);
            }

            return;
        }

        // A batch can still be aborted, and has done nothing then.
        if (record.IsPrepared)
        {
            _preparesOfOtherShards.Remove((batch, key));
            return;
        }

        if (OtherShardsCopies.HadLost(record))
            return;
        DropWhatOthersAdded(record);
        if (OtherShardsCopies.IsCopy(record))
        {
            DropPreparesInCopy(record);
            // The late one is newer than this copy too. The row stays the other shard's.
            if (record.IsMigrated && _rowsOfOtherShards.Contains(key) && _entries.TryGetValue(key, out var late) && IsStillACopy(key, late) && record.Timestamp < late.Timestamp)
                return;
        }

        EndWhatIsOtherShards(key, record.Timestamp, isPlain: !record.IsMerge && record is { Delta: null, JoinedAs: null }, isIncrease: record.Delta is not null, isTold: OtherShardsCopies.IsToldChange(record));
    }

    private void EndWhatIsOtherShards(Guid batch)
    {
        if (_rowsOfOtherShards.Count == 0 || !_pendingTx.TryGetValue(batch, out var prepared))
            return;
        foreach (var (key, value) in prepared)
        {
            if (!_preparesOfOtherShards.Contains((batch, key)) && !_endedByOtherShards.Contains((batch, key)) && !(_deletesUnderRows.TryGetValue(key, out var under) && under >= value.Timestamp))
            {
                var isIncrease = _pendingTxDeltas.GetValueOrDefault(batch)?.ContainsKey(key) == true;
                EndWhatIsOtherShards(key, value.Timestamp, isPlain: !isIncrease, isIncrease);
            }
        }
    }

    private void EndWhatIsOtherShards(string key, HybridLogicalClock stamp, bool isPlain, bool isIncrease, bool isTold = false)
    {
        if (!_rowsOfOtherShards.Remove(key) || !_entries.TryGetValue(key, out var row) || !OtherShardsCopies.EndsBefore(stamp, isPlain, isTold, row))
            return;
        _entries.Remove(key);
        _rowsBelowOpenDeletes.Remove(key);
        // As on the live leaf.
        if (isPlain)
            _deletesUnderRows.Remove(key);
        if (isIncrease && row.IsTombstone && OtherShardsCopies.DeleteUnder(stamp, row.Timestamp) is var delete && !(_deletesUnderRows.TryGetValue(key, out var held) && held >= delete))
            _deletesUnderRows[key] = delete;
    }

    /// <summary>As on the live leaf: the row is the other shard's from then on.</summary>
    private void NoteCopyReplacedBy(in LatticeMutation record)
    {
        if (record.IsMerge && IsOtherShards(record) && _entries.TryGetValue(record.Key, out var row) && IsStillACopy(record.Key, row) && record.Timestamp > row.Timestamp)
            _rowsOfOtherShards.Add(record.Key);
    }

    /// <summary>
    /// As on the live leaf (issue #7131): what another shard has prepared before this copy is done in it, and not once more at the batch's end. The leaf has
    /// a second look at that end, for one that is open and reads the prepare again behind its own copy. A fold needs none: the records of a key
    /// stand in one log partition in their order, so whoever folds such a prepare folds the copy after it.
    /// </summary>
    private void DropPreparesInCopy(in LatticeMutation copy)
    {
        foreach (var batch in _batchesByKey.Of(copy.Key)?.ToArray() ?? [])
        {
            if (!_preparesOfOtherShards.Contains((batch, copy.Key)) || _pendingTx.GetValueOrDefault(batch) is not { } prepared
                || !prepared.TryGetValue(copy.Key, out var change))
                continue;
            // As on the live leaf: the copy names the batch as open. A delete or value it names apart, with what stays after it, and that ends this shard's older changes too.
            if (copy.DeleteScope?.OpenBatches?.AsSpan().Contains(batch) == true || (copy.DeleteScope?.WhatStays is { } open && Array.Exists(open, one => one.Batch == batch && one.ReplacesAt is not null)))
            {
                _preparesOfOtherShards.Remove((batch, copy.Key));
                continue;
            }

            var isPlain = !_preparedChanges.Contains((batch, copy.Key));
            if (change.IsTombstone || change.Timestamp > copy.Timestamp
                || (isPlain && OtherShardsCopies.MayCountUnder(copy, change.Timestamp, DeclaredKind)))
                continue;
            // As on the live leaf: the batch ends an older one's change with its value, at once if the copy is that very value, and at its end if the copy is newer.
            var isItsValue = change.Timestamp == copy.Timestamp && isPlain && copy.Value is { } sent && sent.AsSpan().SequenceEqual(change.Value);
            if (isPlain && RemovesOlderChanges(batch, copy.Key, change))
            {
                if (isItsValue)
                    CancelChangesBeforeBatchDelete(copy.Key, change, isOtherShards: false);
                else if (HasOlderChange(copy.Key, change))
                    continue;
            }

            // As on the live leaf: the copy is the batch's very value, and what is older goes.
            if (isItsValue
                && _entries.TryGetValue(copy.Key, out var row) && !row.IsTombstone
                && (row.Timestamp < change.Timestamp || (row.Timestamp == change.Timestamp && !change.Value.AsSpan().SequenceEqual(row.Value))))
            {
                RemoveRow(copy.Key);
                if (row.Timestamp == change.Timestamp)
                    MergeIntoEntries(copy.Key, change with { IsMigrated = IsStillACopy(copy.Key, row) });
            }

            DropPrepare(batch, copy.Key, prepared);
            _toldHere.Add((batch, copy.Key));
        }
    }

    /// <summary>As on the live leaf (<c>EndsOlderChange</c>).</summary>
    private bool HasOlderChange(string key, LwwValue<byte[]> value) =>
        _pendingTxDeltas.Count > 0 && _batchesByKey.Of(key)?.Exists(other => _pendingTxDeltas.GetValueOrDefault(other)?.ContainsKey(key) == true
            && _pendingTx.GetValueOrDefault(other)?.TryGetValue(key, out var change) == true && BPlusLeafGrain.IsBeforeBatchDelete(NamedBy(other, key), change, value)) == true;

    private void DropPrepare(Guid batch, string key, Dictionary<string, LwwValue<byte[]>> prepared)
    {
        prepared.Remove(key);
        _pendingTxDeltas.GetValueOrDefault(batch)?.Remove(key);
        _valuesUnderPrepares.Remove((batch, key));
        _preparesOfOtherShards.Remove((batch, key));
        _batchesByKey.Remove(key, batch);
    }

    private bool HoldsUntoldCopy(string key, in LwwValue<byte[]> row) =>
        _copiesUnderRows.ContainsKey(key) || row.Timestamp <= _deletesUnknownUpTo;

    // The exception that a leaf makes for a copied counter is for a move that is under way. A backup is made by the shard that has the slot.
    private bool IsOutOfReach(in LatticeMutation delete, string key) => IsOtherShards(delete) && !_rowsOfOtherShards.Contains(key);

    /// <summary>
    /// As on the live leaf (issue #7067): a copy that another shard logged says nothing about what this one has written or deleted.
    /// No copy is logged as a change, so the leaf need not ask for that.
    /// </summary>
    private bool IsOverOwnRow(in LatticeMutation record) =>
        (record.IsMerge || record.IsRowLeftByCommit) && IsOtherShards(record) && !_rowsOfOtherShards.Contains(record.Key)
        && OtherShardsCopies.IsPassedOver(record, _entries.TryGetValue(record.Key, out var row), IsStillACopy(record.Key, row), GetMode(record.Key) is not null, row);

    private bool IsUnderNewerDelete(in LatticeMutation record) =>
        OtherShardsCopies.IsCopy(record) && IsOtherShards(record) && _entries.TryGetValue(record.Key, out var row) && row.IsTombstone && record.Timestamp < row.Timestamp;

    private void ApplyDeleteRange(in LatticeMutation mutation)
    {
        var endExclusive = mutation.EndExclusiveKey;
        if (endExclusive is null)
            return;
        var startInclusive = mutation.Key;
        if (string.CompareOrdinal(startInclusive, endExclusive) >= 0)
            return;

        List<string>? toRewrite = null;
        if (mutation.MatchedKeys is { } matchedKeys)
        {
            // Mirrors the live leaf (issue #7057): a listed key gets the tombstone also without a row.
            var isOwn = !IsOtherShards(mutation);
            foreach (var key in matchedKeys)
            {
                if (string.CompareOrdinal(key, startInclusive) < 0
                    || string.CompareOrdinal(key, endExclusive) >= 0)
                    continue;
                if (isOwn || _entries.ContainsKey(key))
                    (toRewrite ??= []).Add(key);
            }
        }
        else
        {
            foreach (var (key, _) in _entries)
            {
                if (string.CompareOrdinal(key, startInclusive) < 0)
                    continue;
                if (string.CompareOrdinal(key, endExclusive) >= 0)
                    break;
                (toRewrite ??= []).Add(key);
            }
        }

        CancelPreparesSettledBefore(mutation);
        var delete = mutation;
        toRewrite?.RemoveAll(key => IsOutOfReach(delete, key));
        if (toRewrite is null)
            return;

        var tombstone = new LwwValue<byte[]>
        {
            Value = null,
            Timestamp = mutation.Timestamp,
            IsTombstone = true,
            ExpiresAtTicks = 0,
            OriginClusterId = LatticeRowOrigin.FromRecord(mutation.OriginClusterId, _localOrigin),
            VectorClock = mutation.VectorClock,
        };

        foreach (var key in toRewrite)
        {
            StoreDelete(mutation, key, tombstone);
        }
    }

    /// <summary>
    /// Mirrors the live leaf (issue #7006, see <see cref="DeleteScope"/>): the delete also removes
    /// what batches settled before it had prepared on its keys.
    /// </summary>
    private void CancelPreparesSettledBefore(in LatticeMutation delete)
    {
        if (delete.DeleteScope is not { } scope)
            return;

        foreach (var (txId, prepared) in _pendingTx)
        {
            var deltas = _pendingTxDeltas.GetValueOrDefault(txId);
            foreach (var (key, value) in prepared)
            {
                if (value.Timestamp >= delete.Timestamp || !scope.Covers(delete, key)
                    || !(_stampedHere.Contains((txId, key))
                        || (_carriedPrepares.TryGetValue((txId, key), out var at) && scope.HadTakenIn(delete, at)))
                    || (deltas?.ContainsKey(key) == true && scope.OpenBatches?.AsSpan().Contains(txId) == true)
                    || (IsOtherShards(delete) && !_preparesOfOtherShards.Contains((txId, key))))
                    continue;
                deltas?.Remove(key);
                // As on the live leaf: a delete that says nothing over the row here removes the prepare alone.
                if (IsOtherShards(delete) && _entries.ContainsKey(key) && (delete.Kind == MutationKind.DeleteRange ? IsOutOfReach(delete, key) : IsOverOwnRow(delete)))
                    DropPrepare(txId, key, prepared);
                else
                    StorePlainValue(key, BuildLww(delete, isTombstone: true));
            }
        }
    }

    /// <summary>As on the live leaf (issue #7173).</summary>
    private void CancelChangesReplacedBy(in LatticeMutation write)
    {
        if (_batchesByKey.Of(write.Key) is not { } batches || IsPeersWholeState(write) || RowsLoggedByOlderSilos.IsSilent(write))
            return;
        var (key, scope) = (write.Key, write.DeleteScope ?? DeleteScope.NoneOpen);
        foreach (var txId in batches)
        {
            if (_pendingTxDeltas.GetValueOrDefault(txId) is { } deltas && deltas.ContainsKey(key)
                && _pendingTx.GetValueOrDefault(txId)?.TryGetValue(key, out var change) == true && change.Timestamp < write.Timestamp
                && (_stampedHere.Contains((txId, key)) || (_carriedPrepares.TryGetValue((txId, key), out var at) && scope.HadTakenIn(write, at)))
                && scope.OpenBatches?.AsSpan().Contains(txId) != true && (!IsOtherShards(write) || _preparesOfOtherShards.Contains((txId, key))))
                deltas.Remove(key);
        }
    }

    /// <summary>
    /// The order the deferred records are applied in: range deletes that say which batches were open
    /// first, then the rest as read, and last the ends that another shard has logged for a batch of this one, as on the live
    /// leaf (issue #7190). See <see cref="DeleteScope"/>.
    /// </summary>
    public IEnumerable<LatticeMutation> InApplyOrder(IReadOnlyCollection<LatticeMutation> deferred)
    {
        var before = 0;
        foreach (var record in deferred)
        {
            var place = PlaceInApplyOrder(record);
            if (place < before)
                return [.. deferred.OrderBy(m => PlaceInApplyOrder(m))];
            before = place;
        }

        return deferred;
    }

    private int PlaceInApplyOrder(in LatticeMutation record) => record.DeleteScope is not null ? 0 : IsOtherShardsCopyOfEnd(record) ? 2 : 1;

    private bool IsOtherShardsCopyOfEnd(in LatticeMutation end)
    {
        if (end.Kind is not (MutationKind.TxCommit or MutationKind.TxAbort) || !IsOtherShards(end) || !_pendingTx.TryGetValue(end.TransactionId, out var prepared))
            return false;
        foreach (var key in prepared.Keys)
        {
            if (!_preparesOfOtherShards.Contains((end.TransactionId, key)))
                return true;
        }

        return false;
    }

    private readonly Dictionary<string, (HybridLogicalClock EndedAt, HybridLogicalClock PreparedAt)> _endsOfPlainValues = new(StringComparer.Ordinal);

    /// <summary>The newest delete of a single key that does not say which batches it had found open.</summary>
    private readonly Dictionary<string, HybridLogicalClock> _silentDeletes = new(StringComparer.Ordinal);

    /// <summary>As on the live leaf (issue #7190).</summary>
    private void CancelChangesReplacedAfterEnd(in LatticeMutation end)
    {
        if (end.Timestamp == default || !_pendingTx.TryGetValue(end.TransactionId, out var prepared))
            return;
        var (txId, endedAt) = (end.TransactionId, end.Timestamp);
        var isCopy = IsOtherShardsCopyOfEnd(end);
        var changes = _pendingTxDeltas.GetValueOrDefault(txId);
        foreach (var (key, value) in prepared)
        {
            // v10.6.0 does not say on which delete a change was made, nor what a delete had found open. This build's prepares always say it. The change was over before
            // the delete that the row is now. One that was made here after the delete has a newer prepare, since the leaf's clock had taken the delete in, and this shard's
            // end is newer still. But if only another shard's record of the end is there, its stamp is from that shard's clock. Not so where the delete is a late one of
            // another shard: this shard's change ends that, also from a clock behind.
            if (changes?.ContainsKey(key) == true && NamedBy(txId, key) is null && (string.IsNullOrEmpty(value.OriginClusterId) || value.OriginClusterId == _localOrigin)
                && (!_rowsOfOtherShards.Contains(key) || _preparesOfOtherShards.Contains((txId, key)))
                && _silentDeletes.TryGetValue(key, out var deletedAt) && value.Timestamp < deletedAt && endedAt < deletedAt && _entries.TryGetValue(key, out var deleted) && deleted.IsTombstone && deleted.Timestamp == deletedAt)
            {
                changes.Remove(key);
                continue;
            }

            if (value.IsTombstone || !string.IsNullOrEmpty(value.OriginClusterId))
                continue;
            if (changes?.ContainsKey(key) != true)
            {
                if (_batchesByKey.Of(key) is { Count: > 1 })
                    _endsOfPlainValues[key] = (endedAt, value.Timestamp);
                continue;
            }

            // A copy that names nothing, as all are that v10.6.0 has logged, has or has replaced what had ended before its stamp. Not a late one of another
            // shard: that knew nothing of this shard's batch.
            var isMoved = _entries.TryGetValue(key, out var row) && !row.IsTombstone && _copiedRows.Contains(key) && GetMode(key) is null && !_rowsOfOtherShards.Contains(key);
            if (!(isCopy || isMoved || _preparesOfOtherShards.Contains((txId, key))) || endedAt <= value.Timestamp)
                continue;
            HybridLogicalClock? replaced = (isMoved || HasReplacedWhatIsOlder(key, row)) && row.Timestamp != default && string.IsNullOrEmpty(row.OriginClusterId)
                ? row.Timestamp : _deletesUnderRows.TryGetValue(key, out var under) ? under : null;
            if (replaced is { } at && !(NamedBy(txId, key) >= at)
                && (endedAt < at || (_endsOfPlainValues.TryGetValue(key, out var plain) && endedAt < plain.EndedAt && value.Timestamp < plain.PreparedAt)))
                changes.Remove(key);
        }
    }

    /// <summary>As on the live leaf: the batch's changes are gone, and leave the whole values they brought.</summary>
    private void TakeChangesAsWholeValues(Guid txId) => _pendingTxDeltas.Remove(txId);

    private void ApplyTxCommit(Guid txId)
    {
        EndWhatIsOtherShards(txId);
        _terminalApplied.Add(txId);
        _pendingTxDeltas.Remove(txId, out var deltaBucket);
        if (!_pendingTx.Remove(txId, out var bucket))
            return;
        _batchesByKey.Remove(bucket.Keys, txId);
        if (deltaBucket is not null)
            DropChangesThatDoNotCount(txId, bucket, deltaBucket);

        foreach (var (key, prepared) in bucket)
        {
            // The rows here do not say that they are copies. That a prepare was passed on counts only beside another one.
            var value = prepared with { IsMigrated = false };
            var isOtherShards = _preparesOfOtherShards.Remove((txId, key));
            if (_ownPreparesToldByOthers.Remove((txId, key)) || !isOtherShards)
                _rowsOfOtherShards.Remove(key);
            else if (!_entries.ContainsKey(key))
                _rowsOfOtherShards.Add(key);
            // As on the live leaf (CancelChangesOlderThanValue): under this shard's newer row it ends the changes too that this shard took over open.
            var isUnderOwnRow = isOtherShards && !value.IsTombstone && !_rowsOfOtherShards.Contains(key) && _entries.TryGetValue(key, out var own) && own.Timestamp >= value.Timestamp;

            if (deltaBucket is not null && deltaBucket.TryGetValue(key, out var dm) && !IsOverAnotherValue(key, dm.Mode))
            {
                // The change is added to whatever the row holds now, so the sum has to win over it
                // even where the row is newer than the prepare, as on the live leaf.
                var folded = FoldPreparedCrdtDelta(key, dm.Delta, dm.Mode);
                _entries.TryGetValue(key, out var row);
                var stamp = row.Timestamp >= value.Timestamp
                    ? row.Timestamp with { Counter = row.Timestamp.Counter + 1 }
                    : value.Timestamp;
                var above = OpenDeleteAbove(key, value, isOtherShards, NamedBy(txId, key));
                if (row.IsTombstone && !(_deletesUnderRows.TryGetValue(key, out var under) && under >= row.Timestamp))
                    _deletesUnderRows[key] = row.Timestamp;
                MergeIntoEntries(key, value with { Value = folded, Timestamp = stamp, ExpiresAtTicks = BPlusLeafGrain.BringsExpiredBack(row, value.Timestamp, DeclaredKind is not null) ? value.ExpiresAtTicks : Math.Max(value.ExpiresAtTicks, row.ExpiresAtTicks) });
                RecordMode(key, dm.Mode);
                if (above is { } note)
                    _rowsBelowOpenDeletes[key] = note;
                FollowRow(key, row.Timestamp, stamp, value.Timestamp, dm.Delta, dm.Mode);
                if (IsReplacedByOpenBatch(key))
                    NoteChangeInRow(key, row, stamp, new(value, NamedBy(txId, key), dm.Delta, dm.Mode));
            }
            else if (isOtherShards && !_preparedChanges.Contains((txId, key)) && !value.IsTombstone && DeclaredKind is { } declared and not LatticeMergeMode.LwwRegister
                && _entries.TryGetValue(key, out var sum) && !sum.IsTombstone && sum.Timestamp > value.Timestamp)
            {
                // As on the live leaf: a plain value ends under a newer sum.
                if (!HasReplacedWhatIsOlder(key, sum) && !(_deletesUnderRows.TryGetValue(key, out var replaced) && replaced >= value.Timestamp)
                    && TryBuildJoined(new() { Key = key, Kind = MutationKind.Set, Value = value.Value, Timestamp = value.Timestamp, IsMigrated = IsStillACopy(key, sum) }, declared, out var joined))
                {
                    MergeIntoEntries(key, joined);
                    RecordMode(key, declared);
                }
            }
            else if (!_preparedChanges.Contains((txId, key)) && ReplacesPartOfRow(txId, key, value))
            {
                if (RemovesOlderChanges(txId, key, value))
                    CancelChangesBeforeBatchDelete(key, prepared, isOtherShards && !isUnderOwnRow);
            }
            else
            {
                var isBelow = GoesAboveRow(txId, key, value) && _entries.TryGetValue(key, out var newer) && newer.Timestamp >= value.Timestamp;
                StorePlainValue(key, isBelow ? value with { Timestamp = TreeShardConsolidationGrain.JustAbove(_entries[key].Timestamp) } : value);
                if (isBelow && !value.IsTombstone && LaterOpenAbove(key, value.Timestamp) is { } later)
                    _rowsBelowOpenDeletes[key] = later;
                if (RemovesOlderChanges(txId, key, value))
                    CancelChangesBeforeBatchDelete(key, prepared, isOtherShards && !isUnderOwnRow);
            }

            _valuesUnderPrepares.Remove((txId, key));
        }
    }

    /// <summary>For a batch with changes alone, whose lambdas need a closure.</summary>
    private void DropChangesThatDoNotCount(Guid txId, Dictionary<string, LwwValue<byte[]>> bucket, Dictionary<string, (byte[] Delta, LatticeMergeMode Mode)> deltaBucket)
    {
        foreach (var key in deltaBucket.Keys)
        {
            if (_entries.TryGetValue(key, out var expired) && bucket.TryGetValue(key, out var made) && CountsAsDeleted(expired, made.Timestamp))
            {
                DropExpired(key, expired);
                // As on the live leaf (CancelChangesGoneWithRow).
                foreach (var batch in _batchesByKey.Of(key) ?? [])
                {
                    if (_pendingTx.GetValueOrDefault(batch)?.TryGetValue(key, out var change) == true && change.Timestamp < expired.Timestamp)
                        _pendingTxDeltas.GetValueOrDefault(batch)?.Remove(key);
                }
            }

            if (NamedBy(txId, key) is not { } named)
                continue;
            TakeBatchValueItWasMadeOn(key, named);
            // As on the live leaf: what is older was gone when the change was made, and the delete may not have been read yet.
            if (named != HybridLogicalClock.Zero && !(_entries.TryGetValue(key, out var older) && older.Timestamp >= named))
            {
                MergeIntoEntries(key, LwwValue<byte[]>.Tombstone(named) with { IsMigrated = older.IsMigrated });
                _modes.Remove(key);
            }
        }

        // As on the live leaf: the change of a batch lies before the delete of another that was prepared later.
        foreach (var key in deltaBucket.Keys)
        {
            var isOwn = !_preparesOfOtherShards.Contains((txId, key));
            var known = _entries.TryGetValue(key, out var held) && held.IsTombstone ? held.Timestamp
                : _deletesUnderRows.TryGetValue(key, out var under) ? under : default;
            if (known != default && bucket.TryGetValue(key, out var change)
                && _batchesByKey.Of(key)?.Exists(other => _pendingTx.GetValueOrDefault(other)?.TryGetValue(key, out var delete) == true && delete.IsTombstone
                    && delete.Timestamp == known && BPlusLeafGrain.IsBeforeBatchDelete(NamedBy(txId, key), change, delete)
                    && !(isOwn && _preparesOfOtherShards.Contains((other, key)))) == true)
                deltaBucket.Remove(key);

            // Nor does it count below the plain value of another batch that is in the row already and ends later.
            var landed = HasReplacedWhatIsOlder(key, held) ? held.Timestamp : known;
            if (landed != default && bucket.TryGetValue(key, out var staged) && staged.Timestamp < landed && _batchesByKey.Of(key)?.Exists(other =>
                _pendingTx.GetValueOrDefault(other)?.TryGetValue(key, out var value) == true && !value.IsTombstone
                && value.Timestamp == landed && _pendingTxDeltas.GetValueOrDefault(other)?.ContainsKey(key) != true) == true)
                deltaBucket.Remove(key);
        }
    }

    /// <summary>
    /// Call with the held-back records before the first is applied. A change that was prepared before the delete, or such a value, of a batch that
    /// has ended too does not count, whichever of the ends was read first. Not in a tree that declares its kind: as on the live leaf, the delete goes by the row it
    /// meets there, and the ends are applied in the order of the log.
    /// </summary>
    public void CancelChangesBeforeDeletesOf(IEnumerable<LatticeMutation> ends)
    {
        if (DeclaredKind is not null)
            return;
        foreach (var end in ends)
        {
            if (end.Kind != MutationKind.TxCommit)
                continue;
            CancelChangesUnderToldReplacements(end.TransactionId);
            if (!_pendingTx.TryGetValue(end.TransactionId, out var prepared))
                continue;
            foreach (var (key, value) in prepared)
            {
                if (RemovesOlderChanges(end.TransactionId, key, value))
                    CancelChangesBeforeBatchDelete(key, value, _preparesOfOtherShards.Contains((end.TransactionId, key)));
            }
        }
    }

    private HybridLogicalClock? NamedBy(Guid txId, string key) => _valuesUnderPrepares.TryGetValue((txId, key), out var named) ? named : null;

    /// <summary>As on the live leaf: a batch's delete, or its value if that goes by the prepares. Its prepare has been read, and may be drained already.</summary>
    private bool RemovesOlderChanges(Guid txId, string key, in LwwValue<byte[]> ended) => ended.IsTombstone || (!_preparedChanges.Contains((txId, key))
        && BatchValueOrders.Of(_valuesNotByPrepares.TryGetValue((txId, key), out var said) ? said : BatchValueOrder.ByPrepares, DeclaredKind) == BatchValueOrder.ByPrepares);

    /// <summary>As on the live leaf (<c>CancelOlderChanges</c>). A record can name the batches that are <paramref name="spared"/>.</summary>
    private void CancelChangesBeforeBatchDelete(string key, in LwwValue<byte[]> delete, bool isOtherShards, Guid[]? spared = null)
    {
        if (_pendingTxDeltas.Count == 0 || _batchesByKey.Of(key) is not { } onKey)
            return;
        // Whichever are fewer: many batches can have changes, and many can be on the key.
        IReadOnlyCollection<Guid> batches = onKey.Count < _pendingTxDeltas.Count ? onKey : _pendingTxDeltas.Keys;
        foreach (var txId in batches)
        {
            if (_pendingTxDeltas.TryGetValue(txId, out var deltas) && deltas.ContainsKey(key) && spared?.Contains(txId) != true && _pendingTx.TryGetValue(txId, out var prepared) && prepared.TryGetValue(key, out var change)
                && BPlusLeafGrain.IsBeforeBatchDelete(NamedBy(txId, key), change, delete) && (!isOtherShards || _preparesOfOtherShards.Contains((txId, key))))
            {
                deltas.Remove(key);
                // Its whole value would be stored if the delete's tombstone is not in the row yet.
                prepared[key] = LwwValue<byte[]>.Tombstone(change.Timestamp) with { OriginClusterId = change.OriginClusterId, IsMigrated = change.IsMigrated };
            }
        }
    }

    /// <summary>
    /// Whether the row holds something a staged change of <paramref name="kind"/> cannot be added to, as on the live leaf.
    /// </summary>
    private bool IsOverAnotherValue(string key, LatticeMergeMode kind)
    {
        if (!_entries.TryGetValue(key, out var row) || row.IsTombstone || row.Value is not { Length: > 0 } held)
            return false;
        if (GetMode(key) is { } mode && mode != LatticeMergeMode.LwwRegister)
            return mode != kind;
        try
        {
            crdtShapes.TryGet(_shapeTreeId, kind)?.DeserializeState(StripForFold(held));
            return false;
        }
        catch (Exception)
        {
            return true;
        }
    }

    private byte[] FoldPreparedCrdtDelta(string key, byte[] delta, LatticeMergeMode mode)
    {
        var shape = crdtShapes.TryGet(_shapeTreeId, mode)
            ?? throw new InvalidOperationException(
                $"No CrdtShape is registered for tree '{_shapeTreeId}' at mode '{mode}'. "
                + "A prepared CRDT-mode entry cannot fold its typed delta on the snapshot "
                + "leaf's terminal commit without a shape descriptor.");

        // Strip any self-describing version envelope from the durable delta before
        // deserialising (version-agnostic; identity when no versioning is active).
        // The durable WAL delta is stored enveloped at the version it was ingested /
        // upcast to, and this restore-replay fold recovers the same raw body the
        // live leaf's apply folded, so the rebuilt projection is byte-identical.
        //
        // The delta and the stored state both route through this one function
        // deliberately. They were previously two expressions and only the delta one
        // stripped, which handed the shape an enveloped state whose 0xFE magic fails
        // a JSON decode at byte zero - a row that still reads back cleanly but can
        // never be written again, because every retry re-decodes the same bytes.
        // Sharing the expression makes that asymmetry non-expressible here.
        NoteCopyUnder(key);
        return AddTo(shape, _entries.TryGetValue(key, out var existing) && !existing.IsTombstone ? existing.Value : null, delta);
    }

    // The change that was read last, for the list of the changes in the row. Bytes tells which one that is.
    private (byte[]? Bytes, object? Read) _lastDelta;

    private byte[] AddTo(CrdtShape shape, byte[]? state, byte[] delta)
    {
        var read = shape.DeserializeDelta(StripForFold(delta));
        var sum = AddTo(shape, state, read);
        _lastDelta = (delta, read);
        return sum;
    }

    private byte[] AddTo(CrdtShape shape, byte[]? state, object delta)
    {
        var typedState = state is { Length: > 0 } ? shape.DeserializeState(StripForFold(state)) : shape.CreateEmpty();
        shape.MergeDelta(typedState, delta);
        return shape.SerializeState(typedState);
    }

    private void ApplyTxAbort(Guid txId)
    {
        _terminalApplied.Add(txId);
        _pendingTxDeltas.Remove(txId);
        _toldByCopies.Remove(txId);
        if (_pendingTx.Remove(txId, out var bucket))
            _batchesByKey.Remove(bucket.Keys, txId);
    }

    /// <summary>
    /// The transaction ids of the sagas still pending (prepared, terminal not
    /// yet folded), for resolving them against a capture's decision snapshot.
    /// </summary>
    public IReadOnlyCollection<Guid> PendingTransactionIds => _pendingTx.Keys;

    /// <summary>
    /// Resolves every still-pending prepared bucket against a snapshot capture's
    /// decision snapshot (D0) exactly as a live multi-key read resolves it
    /// (issue #4485), then drops the buckets. Per key, the deciding bucket is
    /// chosen with <see cref="AtomicVisibilityGate.SelectDecidingPrepare"/> and
    /// resolved with <see cref="AtomicVisibilityGate.ResolveKey"/>:
    /// <list type="bullet">
    /// <item><description>
    /// a saga Committed in D0 whose terminal has not landed here installs its
    /// prepared value (a CRDT delta is folded into the row), stamped to
    /// dominate the pre-saga row, so the key reads post-saga; if that is a CRDT
    /// delta, those of all other such sagas are folded in too, as a live read does;
    /// </description></item>
    /// <item><description>
    /// a saga Indeterminate in D0 removes the key, which reads as absent (the
    /// #2328 export vocabulary: neither candidate value is asserted);
    /// </description></item>
    /// <item><description>
    /// anything else (InFlight, Aborted, an already-terminal orphan, or a
    /// prepare the row supersedes) leaves the pre-saga row.
    /// </description></item>
    /// </list>
    /// </summary>
    /// <param name="decisions">The per-txid status as of D0, for every pending txid.</param>
    /// <param name="alreadyTerminal">
    /// The sagas whose terminal the source leaf had already applied when it was
    /// frozen; together with the terminals folded from the tail they feed the
    /// orphan guard.
    /// </param>
    public void ResolvePendingAgainst(IReadOnlyDictionary<Guid, TxStatus> decisions, IReadOnlyCollection<Guid>? alreadyTerminal)
    {
        ArgumentNullException.ThrowIfNull(decisions);
        if (_pendingTx.Count == 0)
            return;

        var view = new TxDecisionView(decisions);
        var byKey = new Dictionary<string, List<(Guid TxId, LwwValue<byte[]> Value)>>(StringComparer.Ordinal);
        foreach (var (txId, bucket) in _pendingTx)
        {
            foreach (var (key, value) in bucket)
            {
                if (!byKey.TryGetValue(key, out var list))
                {
                    list = [];
                    byKey[key] = list;
                }

                list.Add((txId, value));
            }
        }

        foreach (var (key, list) in byKey)
        {
            var candidates = new PreparedCandidate[list.Count];
            for (var i = 0; i < list.Count; i++)
            {
                var (txId, value) = list[i];
                var terminal = _terminalApplied.Contains(txId)
                    || (alreadyTerminal is not null && alreadyTerminal.Contains(txId));
                candidates[i] = new PreparedCandidate(
                    view.Resolve(txId),
                    terminal,
                    IsSupersededByRow(key, txId, value)
                        || (_pendingTxDeltas.TryGetValue(txId, out var changes) && changes.ContainsKey(key)
                            && list.Exists(other => RemovesOlderChanges(other.TxId, key, other.Value) && BPlusLeafGrain.IsBeforeBatchDelete(NamedBy(txId, key), value, other.Value) && view.Resolve(other.TxId) == TxStatus.Committed)),
                    value.Timestamp);
            }

            var chosen = AtomicVisibilityGate.SelectDecidingPrepare(candidates);
            if (chosen < 0)
                continue;

            var candidate = candidates[chosen];
            switch (AtomicVisibilityGate.ResolveKey(candidate.Status, candidate.AlreadyTerminal, preparedHiddenByTombstoneOrExpiry: false))
            {
                case PendingReadOutcome.SurfacePrepared:
                    // As for a live read: the changes of all committed batches add up, not only that of the newest.
                    for (var i = 0; IsChange(chosen) && i < list.Count; i++)
                    {
                        if (i != chosen && candidates[i] is { Status: TxStatus.Committed, AlreadyTerminal: false, SupersededByRow: false } && IsChange(i))
                            InstallPrepared(list[i].TxId, key, list[i].Value);
                    }

                    InstallPrepared(list[chosen].TxId, key, list[chosen].Value);
                    break;
                case PendingReadOutcome.Hidden:
                    _entries.Remove(key);
                    _modes.Remove(key);
                    break;
            }

            bool IsChange(int of) => _pendingTxDeltas.TryGetValue(list[of].TxId, out var changes) && changes.TryGetValue(key, out var change) && !IsOverAnotherValue(key, change.Mode);
        }

        _pendingTx.Clear();
        _batchesByKey.Clear();
        _pendingTxDeltas.Clear();
    }

    /// <summary>
    /// Whether the folded row for <paramref name="key"/> already supersedes the
    /// saga's prepared value, by the same comparison the live leaf's commit drain
    /// makes: a newer, non-migrated row wins, and a CRDT-delta prepare is folded
    /// rather than merged so no row supersedes it.
    /// </summary>
    private bool IsSupersededByRow(string key, Guid txId, LwwValue<byte[]> value)
    {
        // As on the live leaf: what was prepared here has its place by its stamp, also beside a row that a division has logged again.
        if (_pendingTxDeltas.TryGetValue(txId, out var deltas) && deltas.TryGetValue(key, out var change) && !IsOverAnotherValue(key, change.Mode))
            return false;
        // As on the live leaf: what is left of a change that was removed is its whole value, and a copied row holds what removed it as any other does.
        var wasRemoved = deltas?.ContainsKey(key) != true && _preparedChanges.Contains((txId, key));
        if (!_entries.TryGetValue(key, out var row) || (row.IsMigrated && !wasRemoved && !_stampedHere.Contains((txId, key))))
            return false;
        return row.Timestamp.CompareTo(value.Timestamp) > 0 && !GoesAboveRow(txId, key, value);
    }

    /// <summary>
    /// Installs a committed saga's prepared value for <paramref name="key"/> as
    /// the folded row, stamped strictly above any existing row so it wins the
    /// row-level merge exactly as the live commit drain's re-stamp does.
    /// </summary>
    private void InstallPrepared(Guid txId, string key, LwwValue<byte[]> value)
    {
        if (_entries.TryGetValue(key, out var expired) && _pendingTxDeltas.GetValueOrDefault(txId)?.ContainsKey(key) == true && CountsAsDeleted(expired, value.Timestamp))
            DropExpired(key, expired);
        var stamp = value.Timestamp;
        if (_entries.TryGetValue(key, out var row) && row.Timestamp.CompareTo(stamp) >= 0)
        {
            stamp = new HybridLogicalClock
            {
                WallClockTicks = row.Timestamp.WallClockTicks,
                Counter = row.Timestamp.Counter + 1,
            };
        }

        if (_pendingTxDeltas.TryGetValue(txId, out var deltas) && deltas.TryGetValue(key, out var dm) && !IsOverAnotherValue(key, dm.Mode))
        {
            var folded = FoldPreparedCrdtDelta(key, dm.Delta, dm.Mode);
            _entries[key] = value with { Value = folded, Timestamp = stamp, IsTombstone = false, ExpiresAtTicks = BPlusLeafGrain.BringsExpiredBack(row, value.Timestamp, DeclaredKind is not null) ? value.ExpiresAtTicks : Math.Max(value.ExpiresAtTicks, row.ExpiresAtTicks) };
            RecordMode(key, dm.Mode);
            return;
        }

        _entries[key] = value with { Timestamp = stamp };
        _modes.Remove(key);
    }

    private void ApplyTombstoneReap(in LatticeMutation mutation)
    {
        if (!_entries.TryGetValue(mutation.Key, out var existing) || (IsOtherShards(mutation) && !_rowsOfOtherShards.Contains(mutation.Key)))
            return;
        if (existing.Timestamp > mutation.Timestamp)
            return;
        var nowTicks = DateTimeOffset.UtcNow.Ticks;
        // As on the live leaf: a CRDT row older than the reaped one is what a range delete had removed, and
        // a copied row can be one without its log saying so (issue #7078).
        if (!existing.IsTombstone && !existing.IsExpired(nowTicks)
            && (existing.Timestamp == mutation.Timestamp || !(existing.IsMigrated || _copiedRows.Contains(mutation.Key) || _modes.ContainsKey(mutation.Key))))
            return;
        RemoveRow(mutation.Key);
        if (!IsOtherShards(mutation))
            NoteUnplacedChange(mutation.Key, mutation.Timestamp);
        // As on the live leaf: a batch's value that is applied later has to meet a tombstone.
        foreach (var (txId, prepared) in _pendingTx)
        {
            if (!prepared.TryGetValue(mutation.Key, out var value)
                || (IsOtherShards(mutation) && !_preparesOfOtherShards.Contains((txId, mutation.Key))))
                continue;
            _entries[mutation.Key] = LwwValue<byte[]>.Tombstone(mutation.Timestamp) with { IsMigrated = existing.IsMigrated };
            if (value.Timestamp < mutation.Timestamp && _pendingTxDeltas.TryGetValue(txId, out var deltas))
                deltas.Remove(mutation.Key);
        }
    }
}
