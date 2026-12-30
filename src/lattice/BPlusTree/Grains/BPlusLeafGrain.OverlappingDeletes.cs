using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Writes that overlap a delete on the leaf (issues #7022, #7027 and #7142). Each has its stamp before it
/// is logged and lands afterwards, so another call can come in between. The log orders them by
/// their stamps, and the leaf has to end up with the same, or the next opening shows something else.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item>A write stamped before a delete is deleted when it lands after it, if the delete found the key
/// (issue #7057). If it did not, the delete says nothing about the key, and the write stays. A write that
/// is sent once the delete has answered gets a later stamp, since the delete moved this leaf's clock past
/// its own, and is not touched.</item>
/// <item>A CRDT change that comes while a delete of its key is being logged waits for it. It would
/// be added to the amount the delete is about to remove, under a stamp the delete then loses to.
/// The delete waits for no one, so the wait ends with its log append, however that ends.</item>
/// <item>Removing an expired row counts as a delete of it (issue #7142): a change waits, and then starts
/// from nothing. A row whose change is being logged already is left for the next pass.</item>
/// </list>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// How much older than a delete a write's stamp may be to be taken for one that was being
    /// logged beside it: well past the time any append may take. A write that brings an older stamp
    /// along is left as it is.
    /// </summary>
    private static readonly TimeSpan OverlapMemory = TimeSpan.FromMinutes(2);

    private List<DeleteBeingLogged>? _deletesBeingLogged;

    private List<(LatticeMutation Delete, LwwValue<byte[]> Tombstone)>? _recentDeletes;

    /// <summary>The newest stamp in <see cref="_recentDeletes"/>; nearly every write is above it.</summary>
    private HybridLogicalClock _newestDelete;

    /// <summary>A delete from its stamp until it is applied or has failed.</summary>
    private sealed class DeleteBeingLogged(BPlusLeafGrain leaf, string start, string? endExclusive, HashSet<string>? keys = null) : IDisposable
    {
        private TaskCompletionSource? _ended;

        internal Task Ended => (_ended ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;

        internal bool Reaches(string key) => keys is not null ? keys.Contains(key) : endExclusive is null
            ? key == start
            : string.CompareOrdinal(key, start) >= 0 && string.CompareOrdinal(key, endExclusive) < 0;

        public void Dispose()
        {
            if (leaf._deletesBeingLogged?.Remove(this) == true)
                _ended?.SetResult();
        }
    }

    /// <summary>Call as the delete is stamped. Dispose once it is applied, and on every way out.</summary>
    private DeleteBeingLogged? BeginLoggingDelete(string start, string? endExclusive)
    {
        // Only a CRDT change looks at a single delete; a plain write settles against its row. A live row
        // of no known kind can be a copied counter, and the change that tells may come while this is logged.
        if (endExclusive is null && !IsCrdtRow(start) && !(Cache.TryPeekRow(start, out var row, out _) && !row.IsTombstone))
            return null;

        return NoteDeleteBeingLogged(start, endExclusive);
    }

    /// <summary>
    /// The same for a plain write or a delete that finds another cluster's change open, in a tree that takes plain writes. The change gets no stamp above
    /// this leaf's clock there, so the write would remove it if the batch ended now, and an opening would keep it.
    /// </summary>
    private DeleteBeingLogged? BeginLoggingOverTheirChange(string key) =>
        HasTheirOpenChangeOf(key) && !IsCrdtTree ? NoteDeleteBeingLogged(key, endExclusive: null) : null;

    /// <summary>The same for several keys.</summary>
    private DeleteBeingLogged? BeginLoggingOverTheirChanges(List<KeyValuePair<string, byte[]>> entries)
    {
        if (_pendingTxDeltas is not { Count: > 0 } || IsCrdtTree)
            return null;
        HashSet<string>? keys = null;
        foreach (var (key, _) in entries)
        {
            if (HasTheirOpenChangeOf(key))
                (keys ??= new(StringComparer.Ordinal)).Add(key);
        }

        return keys is null ? null : NoteDeleteBeingLogged(string.Empty, endExclusive: null, keys);
    }

    private bool HasTheirOpenChangeOf(string key)
    {
        if (_pendingTxDeltas is not { Count: > 0 } || _batchesByKey.Of(key) is not { } batches)
            return false;
        foreach (var batch in batches)
        {
            if (IsCrdtChange(batch, key) && _pendingTx?.GetValueOrDefault(batch)?.GetValueOrDefault(key).OriginClusterId is { Length: > 0 })
                return true;
        }

        return false;
    }

    private DeleteBeingLogged NoteDeleteBeingLogged(string start, string? endExclusive, HashSet<string>? keys = null)
    {
        var delete = new DeleteBeingLogged(this, start, endExclusive, keys);
        (_deletesBeingLogged ??= []).Add(delete);
        return delete;
    }

    /// <summary>Keys of CRDT rows with an expiry that a change is being added to, once for each change.</summary>
    private List<string>? _expiringRowsInChange;

    /// <summary>
    /// Call as a CRDT change reads the row it is added to, and dispose once it is applied. Were the row removed in
    /// between, the log would hold the change with or without the old amount, depending on which record came first.
    /// </summary>
    private ChangeOfExpiringRow BeginChangeOfExpiringRow(string key, in LwwValue<byte[]> row)
    {
        if (row.ExpiresAtTicks == 0)
            return default;

        (_expiringRowsInChange ??= []).Add(key);
        return new(_expiringRowsInChange, key);
    }

    private readonly struct ChangeOfExpiringRow(List<string> changes, string key) : IDisposable
    {
        public void Dispose() => changes?.Remove(key);
    }

    /// <summary>CRDT changes and copies from their stamp until their row is stored.</summary>
    private List<(string Key, HybridLogicalClock Stamp)>? _changesBeingLogged;

    /// <summary>Call as a CRDT change is stamped. Dispose once its row is stored, and on every way out.</summary>
    private ChangeBeingLogged BeginLoggingChange(string key, HybridLogicalClock stamp)
    {
        (_changesBeingLogged ??= []).Add((key, stamp));
        return new(_changesBeingLogged, (key, stamp));
    }

    private readonly struct ChangeBeingLogged(List<(string Key, HybridLogicalClock Stamp)> changes, (string Key, HybridLogicalClock Stamp) change) : IDisposable
    {
        public void Dispose() => changes?.Remove(change);
    }

    /// <summary>
    /// Whether a change of the CRDT row of <paramref name="key"/> is being logged that is newer than a delete which
    /// brought <paramref name="delete"/> along (issue #7033). The delete then leaves the row alone, as it does once the
    /// change has landed: an opening adds the change to the row it finds in the log, and the delete is older than both.
    /// </summary>
    private bool IsNewerChangeBeingLogged(string key, HybridLogicalClock delete)
    {
        for (var i = 0; i < (_changesBeingLogged?.Count ?? 0); i++)
        {
            if (_changesBeingLogged![i].Stamp > delete && _changesBeingLogged[i].Key == key)
                return true;
        }

        return false;
    }

    /// <summary>
    /// Whether a range delete stamped <paramref name="delete"/> leaves the row of <paramref name="key"/> alone although
    /// it can hold what was there before the delete began (issue #7033). It does not if all that is in it is known to
    /// have come after a delete at least as new. The leaf gives no stamp of its own: the router deletes the key.
    /// </summary>
    private bool OutlivesWithOlderAmounts(string key, in LwwValue<byte[]> row, HybridLogicalClock delete) =>
        IsCrdtRow(key) && (row.Timestamp > delete || IsNewerChangeBeingLogged(key, delete))
        && !((StandsOnlyOn(key) ?? NotedDeleteUnder(key)) >= delete);

    /// <summary>The end of a delete of <paramref name="key"/> that is being logged, or <see langword="null"/> when there is none.</summary>
    private Task? DeleteBeingLoggedOver(string key)
    {
        for (var i = 0; i < (_deletesBeingLogged?.Count ?? 0); i++)
        {
            if (_deletesBeingLogged![i].Reaches(key))
                return _deletesBeingLogged[i].Ended;
        }

        return null;
    }

    /// <summary>Waits until no delete of any of these keys is being logged.</summary>
    private async Task AwaitDeletesUnderAsync(List<KeyValuePair<string, byte[]>> deltas)
    {
        for (var i = 0; _deletesBeingLogged is { Count: > 0 } && i < deltas.Count; i++)
        {
            while (DeleteBeingLoggedOver(deltas[i].Key) is { } delete)
                await delete;
        }
    }

    /// <summary>Waits until no delete of a key the batch changes as a CRDT is being logged.</summary>
    private async Task AwaitDeletesUnderCommitAsync(Guid batch, IReadOnlyDictionary<string, byte[]>? committedValues)
    {
        while (_deletesBeingLogged is { Count: > 0 } && (IsCrdtTree || _pendingTxDeltas?.ContainsKey(batch) == true))
        {
            var delete = (_pendingTx?.GetValueOrDefault(batch)?.Keys ?? Enumerable.Empty<string>())
                .Concat(committedValues?.Keys ?? [])
                .Select(DeleteBeingLoggedOver)
                .FirstOrDefault(static ended => ended is not null);
            if (delete is null)
                return;
            await delete;
        }
    }

    /// <summary>
    /// What a write that lands now leaves in the row: <paramref name="value"/>, or the tombstone of
    /// a delete that was stamped after it, found the key and is already applied.
    /// </summary>
    /// <remarks>
    /// Not for a row that comes in from another leaf or shard: its stamp is from another clock and
    /// does not say whether the write was sent before the delete had answered.
    /// </remarks>
    private LwwValue<byte[]> SettledAgainstDeletes(string key, in LwwValue<byte[]> value)
    {
        if (value.IsTombstone || _recentDeletes is null || value.Timestamp >= _newestDelete)
            return value;

        var settled = value;
        foreach (var (delete, tombstone) in _recentDeletes)
        {
            if (settled.Timestamp < tombstone.Timestamp
                && tombstone.Timestamp.WallClockTicks - value.Timestamp.WallClockTicks <= OverlapMemory.Ticks
                && delete.DeleteScope!.Covers(delete, key))
                settled = tombstone;
        }

        return settled;
    }

    /// <summary>
    /// The stamp for a CRDT change that arrives now. One that brings a stamp from just before a
    /// delete the leaf has applied is new here, and gets a stamp of its own.
    /// </summary>
    private HybridLogicalClock AboveDeletes(string key, HybridLogicalClock stamp)
    {
        if (stamp >= _newestDelete || !SettledAgainstDeletes(key, new() { Timestamp = stamp }).IsTombstone)
            return stamp;

        return state.State.Clock = HybridLogicalClock.Tick(state.State.Clock);
    }

    /// <summary>
    /// Whether a delete stamped after the CRDT change, and applied while the change was being
    /// logged, has removed it. The row then holds the delete.
    /// </summary>
    private bool IsDeletedWhileLogged(string key, in LwwValue<byte[]> change)
    {
        if (Cache.TryPeekRow(key, out var row, out _) && row.Timestamp > change.Timestamp && (row.IsTombstone || HasReplacedWhatIsOlder(key, row)))
            return true;

        var settled = SettledAgainstDeletes(key, change);
        if (!settled.IsTombstone)
            return false;
        StoreEntry(key, settled);
        return true;
    }

    /// <summary>
    /// The delete is applied: writes stamped before it may still land, or stand behind it in
    /// the log an opening reads.
    /// </summary>
    private void RememberDelete(in LatticeMutation delete, in LwwValue<byte[]> tombstone)
    {
        var recent = _recentDeletes ??= [];
        var stamp = tombstone.Timestamp.WallClockTicks;
        if (recent.Count % 64 == 0)
            recent.RemoveAll(earlier => stamp - earlier.Tombstone.Timestamp.WallClockTicks > OverlapMemory.Ticks);
        recent.Add((delete, tombstone));
        if (tombstone.Timestamp > _newestDelete)
            _newestDelete = tombstone.Timestamp;
    }
}
