using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Which rows and prepares the leaf knows only from another shard's records. The log is shared by
/// all shards, and every leaf reads the range deletes of all of them. Such a delete says nothing
/// about what this shard wrote: the other shard had nothing of it, and its stamp is from a clock
/// that this shard's writes do not follow. A write acknowledged after the delete, or a batch
/// committed after it, can lie below it (issue #7052). So another shard's range delete removes
/// only what the leaf has read from another shard's records.
/// </summary>
/// <remarks>
/// A running leaf holds nothing but what its own shard logged, copied rows and copied tombstones
/// among it, so an opening ends up with the same. The records from before a key came here are read
/// too, once the shard map names this shard for it. The rows they leave are the ones meant here.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    private HashSet<string>? _rowsOfOtherShards;

    private HashSet<(Guid Batch, string Key)>? _preparesOfOtherShards;

    /// <summary>Another shard's record is being applied, so a row it creates is that shard's.</summary>
    private bool _appliesOtherShardsRecord;

    /// <summary>
    /// The shard this leaf's records name. A leaf from before v4.0.0 has no index, nor has one that
    /// divided from it, and logs as shard 0: what shard 0 itself logged cannot be told from its own.
    /// </summary>
    private int LogsAsShard => state.State.ShardIndex ?? 0;

    private bool IsOtherShards(in LatticeMutation record) => record.ShardIndex != LogsAsShard;

    /// <summary>
    /// Call before a record that is read is applied. One of this shard ends what was known only from
    /// another, and is applied as if that shard's delete of the key had not been read.
    /// </summary>
    private void NoteWhoseRecord(in LatticeMutation record)
    {
        _appliesOtherShardsRecord = record.Kind is MutationKind.Set or MutationKind.Delete or MutationKind.DeleteRange && IsOtherShards(record);
        if (_appliesOtherShardsRecord)
        {
            if (record.IsPrepared && _pendingTx?.GetValueOrDefault(record.TransactionId)?.ContainsKey(record.Key) != true)
                (_preparesOfOtherShards ??= []).Add((record.TransactionId, record.Key));
            return;
        }

        if (record.Kind is not (MutationKind.Set or MutationKind.Delete))
            return;
        // A batch can still be aborted, and has done nothing then.
        if (record.IsPrepared)
            _preparesOfOtherShards?.Remove((record.TransactionId, record.Key));
        else if (!(record is { IsMerge: true, IsBackstop: false, IsRowLeftByCommit: false } && IsBelowLateCopy(record.Key, record.IsMigrated, record.Timestamp)))
            EndWhatIsOtherShards(record.Key, record.Timestamp, isPlain: !record.IsMerge && record is { Delta: null, JoinedAs: null });
    }

    /// <summary>
    /// This shard has written, changed or deleted <paramref name="key"/> itself with this <paramref name="stamp"/>: what was known only from
    /// another shard ends. Who has read the other's late copy stamps above it, and what is done then goes on top of it. A
    /// stamp below says that the leaf knew nothing of it, and its own copy is what the caller saw.
    /// </summary>
    private void EndWhatIsOtherShards(string key, HybridLogicalClock stamp, bool isPlain)
    {
        if (_rowsOfOtherShards?.Remove(key) != true)
            return;
        var isBelow = Cache.TryPeekRow(key, out var late, out _) && stamp < late.Timestamp;
        if (_copiesReplacedByOthers?.Remove(key, out var copy) == true)
        {
            if (!isBelow)
                return;
            RemoveEntry(key);
            StoreEntry(key, copy.Row);
            if (copy.Mode is { } mode)
                Cache.SetMergeMode(key, mode);
        }
        else if (late.IsTombstone || (isPlain && isBelow))
        {
            RemoveEntry(key);
        }
    }

    /// <summary>Call before a batch's commit that is read is applied: the same for what this shard had prepared in it.</summary>
    private void EndWhatIsOtherShards(Guid batch)
    {
        if (_rowsOfOtherShards is not { Count: > 0 } || _pendingTx?.TryGetValue(batch, out var prepared) != true)
            return;
        foreach (var (key, value) in prepared!)
        {
            if (!IsPrepareOfOtherShards(batch, key))
                EndWhatIsOtherShards(key, value.Timestamp, isPlain: !IsCrdtChange(batch, key));
        }
    }

    /// <summary>
    /// The copies this shard had logged that a late copy of another shard has replaced (<see cref="NoteCopyReplacedBy"/>), with the kind of
    /// value the leaf knew. Not in a snapshot: an increase that follows after an opening was cut off there lacks what the copy held.
    /// </summary>
    private Dictionary<string, (LwwValue<byte[]> Row, LatticeMergeMode? Mode)>? _copiesReplacedByOthers;

    /// <summary>
    /// Call before a <paramref name="record"/> that is read is applied to its row. If another shard's late copy replaces one of this
    /// shard, the row is known only from the other from then on. What this shard logs after that was done on its own copy, and can
    /// have a stamp below the late one: a running leaf does not read that.
    /// </summary>
    private void NoteCopyReplacedBy(in LatticeMutation record)
    {
        var key = record.Key;
        if (!record.IsMerge || !IsOtherShards(record) || _rowsOfOtherShards?.Contains(key) == true
            || !Cache.TryPeekRow(key, out var row, out _) || record.Timestamp <= row.Timestamp)
            return;
        (_copiesReplacedByOthers ??= [])[key] = (row, Cache.GetMergeMode(key));
        (_rowsOfOtherShards ??= []).Add(key);
    }

    /// <summary>
    /// Whether the row is another shard's single copy that is newer than a copy of this shard with this <paramref name="stamp"/>. The newer of the two
    /// counts, whichever was logged first. What a range delete left is no copy: one that follows was sent after it. If the leaf started with the
    /// tombstone it does not know, and the older copy that came was refused by the open leaf.
    /// </summary>
    private bool IsBelowLateCopy(string key, bool isMigrated, HybridLogicalClock stamp) =>
        isMigrated && _rowsOfOtherShards?.Contains(key) == true && Cache.TryPeekRow(key, out var late, out _) && stamp < late.Timestamp && late.IsMigrated
        && !(late.IsTombstone && _rangeDeletesOfOthers?.TryGetValue(key, out var at) == true && at == late.Timestamp);

    /// <summary>The stamps of the range deletes of other shards that this activation has read and applied to rows of theirs.</summary>
    private Dictionary<string, HybridLogicalClock>? _rangeDeletesOfOthers;

    /// <summary>Call before a <paramref name="row"/> is stored.</summary>
    private void NoteWhoseRow(string key, in LwwValue<byte[]> row)
    {
        if (!_appliesOtherShardsRecord)
        {
            if (IsBelowLateCopy(key, row.IsMigrated, row.Timestamp))
            {
                // The row stays the other shard's.
                if (_copiesReplacedByOthers?.TryGetValue(key, out var copy) != true || copy.Row.Timestamp < row.Timestamp)
                    (_copiesReplacedByOthers ??= [])[key] = (row, null);
                return;
            }

            _rowsOfOtherShards?.Remove(key);
            _copiesReplacedByOthers?.Remove(key);
        }
        else if (!Cache.ContainsKey(key))
            (_rowsOfOtherShards ??= []).Add(key);
    }

    private string[]? CaptureRowsOfOtherShards() => _rowsOfOtherShards is { Count: > 0 } keys ? [.. keys] : null;

    /// <summary>The keys of a batch that is about to be committed whose rows will be another shard's.</summary>
    private string[]? TakePreparesOfOtherShards(Guid batch, Dictionary<string, LwwValue<byte[]>> prepared) =>
        _preparesOfOtherShards is not { Count: > 0 } prepares ? null
            : [.. prepared.Keys.Where(key => prepares.Remove((batch, key))
                && (!Cache.ContainsKey(key) || _rowsOfOtherShards?.Contains(key) == true))];

    /// <summary>
    /// Whether the row of <paramref name="key"/> is out of reach for <paramref name="delete"/>, because
    /// another shard logged it. A counter that was copied here without a word on what had been deleted under
    /// it, and not changed here since, is not: the next copy would be added to the deleted amount.
    /// </summary>
    private bool IsOutOfReach(in LatticeMutation delete, string key) =>
        IsOtherShards(delete) && _rowsOfOtherShards?.Contains(key) != true
        && !(Cache.TryPeekRow(key, out var row, out _) && row.IsMigrated && HoldsUntoldCopy(key, row) && IsCrdtRow(key));

    /// <summary>
    /// Whether a single row that another shard logged as a copy says nothing here, since this shard has
    /// written or deleted the key itself. The other shard can have logged one that came to it late, with a stamp
    /// above what was written here since (issue #7067). Where this shard has no more than a copy too, the newer of
    /// the two counts, as anywhere. Copies only: older silos logged every other single delete as shard 0's
    /// (issue #4929), and it can be this shard's.
    /// </summary>
    private bool IsOverOwnRow(in LatticeMutation record) =>
        record.IsMerge && Cache.TryPeekRow(record.Key, out var row, out _) && !IsStillACopy(row) && IsOutOfReach(record, record.Key);

    /// <summary>
    /// Call when a batch ends. What another shard had prepared in it says nothing about a key whose row this shard
    /// has logged itself and is newer: the copy that came here has what the batch did. A prepare that was still open when
    /// the key was copied is none of these, for a move passes those on first and this shard logs them too. The ends are read in any
    /// order, so it would be done once more, on top of what was done here since (issue #7131). Not so a delete:
    /// releases before 10.2.0 logged every one as shard 0's (issue #4929), and it can be this shard's.
    /// </summary>
    private void DropWhatWasCopiedSince(Guid batch, Dictionary<string, LwwValue<byte[]>> prepared)
    {
        if (_preparesOfOtherShards is not { Count: > 0 } prepares)
            return;
        foreach (var (key, value) in prepared)
        {
            if (!value.IsTombstone && Cache.TryPeekRow(key, out var row, out _) && row.Timestamp >= value.Timestamp
                && _rowsOfOtherShards?.Contains(key) != true && prepares.Remove((batch, key)))
                prepared.Remove(key);
        }
    }

    private bool IsPrepareOfOtherShards(Guid batch, string key) => _preparesOfOtherShards?.Contains((batch, key)) == true;
}
