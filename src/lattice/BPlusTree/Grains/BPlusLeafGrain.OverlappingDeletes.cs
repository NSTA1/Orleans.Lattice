using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Writes that overlap a delete on the leaf (issues #7022 and #7027). Each has its stamp before it
/// is logged and lands afterwards, so another call can come in between. The log orders them by
/// their stamps, and the leaf has to end up with the same, or the next opening shows something else.
/// </summary>
/// <remarks>
/// <list type="bullet">
/// <item>A write stamped before a range delete is deleted when it lands after it. The delete did
/// not see it, because it had not landed. A write that is sent once the delete has answered gets a
/// later stamp, since the delete moved this leaf's clock past its own, and is not touched.</item>
/// <item>A CRDT change that comes while a delete of its key is being logged waits for it. It would
/// be added to the amount the delete is about to remove, under a stamp the delete then loses to.
/// The delete waits for no one, so the wait ends with its log append, however that ends.</item>
/// </list>
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// How much older than a range delete a write's stamp may be to be taken for one that was being
    /// logged beside it: well past the time any append may take. A write that brings an older stamp
    /// along is left as it is.
    /// </summary>
    private static readonly TimeSpan OverlapMemory = TimeSpan.FromMinutes(2);

    private List<DeleteBeingLogged>? _deletesBeingLogged;

    private List<(LatticeMutation Delete, LwwValue<byte[]> Tombstone)>? _recentDeletes;

    /// <summary>The newest stamp in <see cref="_recentDeletes"/>; nearly every write is above it.</summary>
    private HybridLogicalClock _newestDelete;

    /// <summary>A delete from its stamp until it is applied or has failed.</summary>
    private sealed class DeleteBeingLogged(BPlusLeafGrain leaf, string start, string? endExclusive, HybridLogicalClock stamp) : IDisposable
    {
        private TaskCompletionSource? _ended;

        internal HybridLogicalClock Stamp => stamp;

        /// <summary>Keys of writes stamped before the delete that landed since: it did not see them.</summary>
        internal List<string>? Landed { get; set; }

        internal Task Ended => (_ended ??= new(TaskCreationOptions.RunContinuationsAsynchronously)).Task;

        internal bool Reaches(string key) => endExclusive is null
            ? key == start
            : string.CompareOrdinal(key, start) >= 0 && string.CompareOrdinal(key, endExclusive) < 0;

        public void Dispose()
        {
            if (leaf._deletesBeingLogged?.Remove(this) == true)
                _ended?.SetResult();
        }
    }

    /// <summary>Call as the delete is stamped. Dispose once it is applied, and on every way out.</summary>
    private DeleteBeingLogged? BeginLoggingDelete(string start, string? endExclusive, HybridLogicalClock stamp)
    {
        // Only a CRDT change looks at a single delete; a plain write settles against its row.
        if (endExclusive is null && !IsCrdtRow(start))
            return null;

        var delete = new DeleteBeingLogged(this, start, endExclusive, stamp);
        (_deletesBeingLogged ??= []).Add(delete);
        return delete;
    }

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
        while (_deletesBeingLogged is { Count: > 0 } && IsCrdtTree)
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
    /// a range delete that was stamped after it and is already applied.
    /// </summary>
    /// <remarks>
    /// Not for a row that comes in from another leaf or shard: its stamp is from another clock and
    /// does not say whether the write was sent before the delete had answered.
    /// </remarks>
    private LwwValue<byte[]> SettledAgainstDeletes(string key, in LwwValue<byte[]> value)
    {
        if (value.IsTombstone)
            return value;

        for (var i = 0; i < (_deletesBeingLogged?.Count ?? 0); i++)
        {
            var delete = _deletesBeingLogged![i];
            if (value.Timestamp < delete.Stamp && delete.Reaches(key))
                (delete.Landed ??= []).Add(key);
        }

        if (_recentDeletes is null || value.Timestamp >= _newestDelete)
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
    /// range delete the leaf has applied is new here, and gets a stamp of its own.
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
        if (Cache.TryPeekRow(key, out var row, out _) && row.IsTombstone && row.Timestamp > change.Timestamp)
            return true;

        var settled = SettledAgainstDeletes(key, change);
        if (!settled.IsTombstone)
            return false;
        StoreEntry(key, settled);
        return true;
    }

    /// <summary>
    /// The range delete is applied: writes stamped before it may still land, or stand behind it in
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
