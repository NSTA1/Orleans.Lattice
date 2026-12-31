using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Keeps one prepare per batch and key in the leaf's row (issue #7020).
/// <para>
/// A batch that is retried logs the same prepare again with every attempt. An opening leaf
/// recorded each of them, with its value, until the row was larger than the store accepts. Every
/// save of the opening then failed, and the leaf stayed closed.
/// </para>
/// <para>
/// A repeat replaces what it repeats: the live leaf holds one value per batch and key, the one
/// with the newest stamp, and one CRDT change, the one it met last. An older record is dropped
/// only when the newer one wins by both rules, so what the leaf rebuilds does not change.
/// </para>
/// <para>
/// <b>What a position or a snapshot claims stays true.</b> A dropped record counts as recorded, so
/// it does not hold the checkpoint back. The record that replaces it is in the row, or lies above
/// the checkpoint, where the log is not trimmed and the next opening reads it.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// Prepares dropped because a newer one repeats them. <see cref="_pendingTxOffsets"/> remembers
    /// only a batch's lowest offset, which may be one of these.
    /// </summary>
    private HashSet<(int Partition, long Offset)>? _repeatedPrepares;

    /// <summary>The last recorded prepare per batch, key and partition, those of this shard and those of others each by themselves. It may name one that has left the row.</summary>
    private Dictionary<(Guid Transaction, string Key, int Partition, bool IsOtherShards), long>? _lastRecordedPrepare;

    /// <summary>
    /// What two prepares share if one repeats the other. Another shard's record repeats none of this shard, although a move passes on the same prepare: a leaf that opened from it alone would take the
    /// change for one that is done in its row (issue #7131).
    /// </summary>
    private (Guid, string, int, bool) PrepareIdentity(in UnresolvedReplayWorkEntry entry) =>
        (entry.Mutation.TransactionId, entry.Mutation.Key, entry.Partition, IsOtherShards(entry.Mutation));

    /// <summary>
    /// Puts <paramref name="entry"/> in the place of the record it repeats.
    /// </summary>
    /// <returns><see langword="false"/> when it repeats none, and the caller must add it.</returns>
    private bool ReplaceRepeatedPrepare(List<UnresolvedReplayWorkEntry> work, in UnresolvedReplayWorkEntry entry)
    {
        if (_lastRecordedPrepare is null)
        {
            _lastRecordedPrepare = [];
            foreach (var recorded in work)
            {
                if (recorded.Mutation.IsPrepared)
                    _lastRecordedPrepare[PrepareIdentity(recorded)] = recorded.Offset;
            }
        }

        var identity = PrepareIdentity(entry);
        var repeats = _lastRecordedPrepare.TryGetValue(identity, out var last);
        _lastRecordedPrepare[identity] = entry.Offset;
        if (!repeats)
            return false;

        for (var i = 0; i < work.Count; i++)
        {
            if (work[i].Partition != entry.Partition || work[i].Offset != last)
                continue;
            if (!IsRepeatedBy(work[i], entry))
                return false;
            NoteRepeatedPrepare(work[i]);
            work[i] = entry;
            return true;
        }

        return false;
    }

    /// <summary>
    /// Drops the repeats from a restored list, which an earlier build may have filled with them.
    /// The list is in the order of the log.
    /// </summary>
    private void DropRepeatedPrepares(List<UnresolvedReplayWorkEntry> work)
    {
        var last = new Dictionary<(Guid, string, int, bool), int>();
        HashSet<int>? repeated = null;
        for (var i = 0; i < work.Count; i++)
        {
            if (!work[i].Mutation.IsPrepared)
                continue;
            var identity = PrepareIdentity(work[i]);
            if (last.TryGetValue(identity, out var earlier) && IsRepeatedBy(work[earlier], work[i]))
            {
                NoteRepeatedPrepare(work[earlier]);
                (repeated ??= []).Add(earlier);
            }

            last[identity] = i;
        }

        if (repeated is null)
            return;

        var next = 0;
        work.RemoveAll(_ => repeated.Contains(next++));
    }

    private void NoteRepeatedPrepare(in UnresolvedReplayWorkEntry entry)
    {
        (_repeatedPrepares ??= []).Add((entry.Partition, entry.Offset));
        _durableReplayWorkIndex?.Remove((entry.Partition, entry.Offset));
    }

    /// <summary>
    /// Whether a leaf that holds <paramref name="later"/> needs nothing of
    /// <paramref name="earlier"/>, a prepare of the same batch and key. One that is applied and
    /// waits for a snapshot is no longer a pending prepare, and stays.
    /// </summary>
    private bool IsRepeatedBy(in UnresolvedReplayWorkEntry earlier, in UnresolvedReplayWorkEntry later)
    {
        if (later.Offset <= earlier.Offset
            || _replayWorkAwaitingSnapshot?.Contains((earlier.Partition, earlier.Offset)) == true)
            return false;

        var (old, now) = (earlier.Mutation, later.Mutation);
        if (old.Delta is not null && (now.Delta is null || now.ChangeKind != old.ChangeKind))
            return false;

        var byStamp = now.Timestamp.CompareTo(old.Timestamp);
        return byStamp > 0 || (byStamp == 0
            && now.IsTombstone == old.IsTombstone
            && now.ExpiresAtTicks == old.ExpiresAtTicks
            && now.IsMigrated == old.IsMigrated
            && now.OriginClusterId == old.OriginClusterId
            && now.Value.AsSpan().SequenceEqual(old.Value));
    }
}
