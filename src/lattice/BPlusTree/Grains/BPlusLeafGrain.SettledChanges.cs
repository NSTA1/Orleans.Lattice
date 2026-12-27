using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// Changes of batches that a delete has removed since (issue #7044). A snapshot can hold more of the log than it claims.
/// A leaf that opens from it then reads a prepare again whose batch has long ended, asks how, and adds the change once
/// more. That brings back what was deleted. So the snapshot names the changes that a delete has removed.
/// </summary>
/// <remarks>
/// Any other change is added again, to a row that has it. It has to be: a change with an expiry that is read again before
/// it puts that on the row, and the batch's takes it off, as it did the first time.
///
/// It names what is settled, not how far the leaf has read and what is open. A name that is missing brings a deleted
/// amount back, as before; the other way round it would lose a change. The model
/// <c>spec/wal/WalDeleteOrder.tla</c>, variant <c>BatchSnapshot</c>, says the same by <c>taken</c> and <c>open</c>.
/// </remarks>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>
    /// The CRDT changes this activation has settled, or passed over, with an offset their prepare does not stand above, and
    /// the stamp of the row that then held them; zero for one that a delete had removed. Kept until a snapshot claims it.
    /// </summary>
    private Dictionary<(Guid Batch, string Key), (long Offset, HybridLogicalClock HeldAt)>? _settledChanges;

    private const int FirstSweepOfSettledChanges = 1_000;
    private const int MaxSettledChanges = 20_000;
    private int _sweepSettledChangesAt = FirstSweepOfSettledChanges;

    /// <summary>Those the snapshot has named that the leaf opens from, until it has read its log.</summary>
    private HashSet<(Guid Batch, string Key)>? _settledBySnapshot;

    /// <summary>By log partition, the highest offset of a prepare this activation has taken in.</summary>
    private Dictionary<int, long>? _highestPrepares;

    private int PartitionOfKey(string key, int partitions) => WalPartitionHash.Compute(key, Math.Max(1, partitions));

    /// <summary>A prepare was taken in. Its offset is negative if the log did not say it.</summary>
    private void NoteHighestPrepare(int partition, long offset)
    {
        if (offset < 0)
            offset = long.MaxValue;
        _highestPrepares ??= [];
        if (!_highestPrepares.TryGetValue(partition, out var highest) || highest < offset)
            _highestPrepares[partition] = offset;
    }

    /// <summary>The rows hold what the batch did to <paramref name="key"/> from now on, unless a delete has just <paramref name="removed"/> it.</summary>
    private void NoteChangeSettled(Guid batch, string key, bool removed = false) =>
        KeepSettledChange(
            batch, key,
            _highestPrepares?.TryGetValue(PartitionOfKey(key, _options?.WalPartitions ?? 1), out var highest) == true ? highest : long.MaxValue,
            !removed && Cache.TryPeekRow(key, out var row, out _) ? row.Timestamp : default);

    /// <summary>Drops those the leaf's position has passed when many have come together. If the limit is reached all the same it begins anew: what it forgets can come back once deleted, as before.</summary>
    private void KeepSettledChange(Guid batch, string key, long offset, HybridLogicalClock heldAt = default)
    {
        var settled = _settledChanges ??= [];
        if (settled.TryGetValue((batch, key), out var known) || settled.Count < _sweepSettledChangesAt)
        {
            settled[(batch, key)] = (Math.Max(known.Offset, offset), known.HeldAt > heldAt ? known.HeldAt : heldAt);
            return;
        }

        foreach (var ((claimedBatch, claimedKey), (at, _)) in settled)
        {
            if (at <= GetCurrentCheckpointForPartition(PartitionOfKey(claimedKey, _options?.WalPartitions ?? 1)))
                settled.Remove((claimedBatch, claimedKey));
        }

        if (settled.Count >= MaxSettledChanges)
            settled.Clear();
        _sweepSettledChangesAt = Math.Clamp(settled.Count * 2, FirstSweepOfSettledChanges, MaxSettledChanges);
        settled[(batch, key)] = (offset, heldAt);
    }

    /// <summary>Whether a delete has removed what this prepare's batch did to its key, so that it is not taken in again.</summary>
    private bool IsSettledChange(in LatticeMutation prepare)
    {
        if (!prepare.IsPrepared || prepare.Delta is null || (_settledBySnapshot is null && _settledChanges is null))
            return false;
        var change = (prepare.TransactionId, prepare.Key);
        return _settledBySnapshot?.Contains(change) == true
            || (_settledChanges?.TryGetValue(change, out var settled) == true && WasRemovedSince(prepare.Key, settled.HeldAt));
    }

    private bool WasRemovedSince(string key, HybridLogicalClock heldAt) =>
        heldAt == default || !Cache.TryPeekRow(key, out var row, out _) || row.IsTombstone || NotedDeleteUnder(key) >= heldAt;

    /// <summary>A prepare that <see cref="IsSettledChange"/> was read, and is passed over. The next snapshot may not claim it either.</summary>
    private void NoteSettledChangeRead(in LatticeMutation prepare) =>
        KeepSettledChange(prepare.TransactionId, prepare.Key, LatticeApplyOffsetContext.Current ?? long.MaxValue);

    /// <summary>The settled changes that a delete has removed, for a snapshot that claims the log up to <paramref name="claims"/>. Call in the turn that copies the rows.</summary>
    private Dictionary<string, Guid[]>? CaptureSettledChanges(long[] claims)
    {
        foreach (var ((batch, key), (offset, _)) in _settledChanges ?? [])
        {
            if (offset <= claims[PartitionOfKey(key, claims.Length)])
                _settledChanges!.Remove((batch, key));
        }

        return SettledChangesFrom(null);
    }

    /// <summary>Those from <paramref name="splitKey"/> on: also what a division passes on at the new leaf's birth.</summary>
    private Dictionary<string, Guid[]>? SettledChangesFrom(string? splitKey)
    {
        Dictionary<string, HashSet<Guid>>? named = null;
        var removed = (_settledChanges ?? []).Where(change => WasRemovedSince(change.Key.Key, change.Value.HeldAt)).Select(static change => change.Key);
        foreach (var (batch, key) in removed.Concat(_settledBySnapshot ?? []))
        {
            if (string.CompareOrdinal(key, splitKey) < 0 || !DeclaresKey(key))
                continue;
            named ??= new(StringComparer.Ordinal);
            if (!named.TryGetValue(key, out var batches))
                named[key] = batches = [];
            batches.Add(batch);
        }

        return named?.ToDictionary(static change => change.Key, static change => change.Value.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>The new leaf does not know where the prepares stand, so it keeps these until it opens again.</summary>
    private void AdoptSettledChangesAtBirth(Dictionary<string, Guid[]>? named)
    {
        foreach (var (key, batches) in named ?? [])
        {
            foreach (var batch in batches)
                KeepSettledChange(batch, key, long.MaxValue);
        }
    }

    private void AdoptSettledChanges(Dictionary<string, Guid[]>? named)
    {
        _settledChanges = null;
        _settledBySnapshot = null;
        foreach (var (key, batches) in named ?? [])
        {
            foreach (var batch in batches)
                (_settledBySnapshot ??= []).Add((batch, key));
        }
    }
}
