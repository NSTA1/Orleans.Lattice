using Orleans.Lattice.BPlusTree.State;
using Orleans.Lattice.Primitives;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// A leaf that is born by a division can read the log from before its birth. It does so if a batch was open on a key that moved, to find
/// that batch's prepare. It then meets the prepares of batches that had ended long before, and not always their ends. Such a change
/// would be added once more to what has replaced it since.
/// <para>
/// So the donor says up to where it has read each partition, with the batches that are open: any other prepare up to there was settled
/// before the birth, and what is left of it is in the rows that move. The two always travel together, by the birth, in the leaf's row and in
/// its snapshots. Without the position the leaf knows nothing, and takes in every prepare it reads, as v10.6.0 does.
/// </para>
/// </summary>
internal sealed partial class BPlusLeafGrain
{
    /// <summary>Per partition, up to where only the batches in <see cref="_openAtBirth"/> were open when this leaf was born.</summary>
    private long[]? _settledAtBirth;

    /// <summary>Every batch this activation was told of as open. One stays here when it ends.</summary>
    private HashSet<(Guid Batch, string Key)>? _openAtBirth;

    /// <summary>Takes both from the one place that has them. Never a position from here and the names from there: a name that is missing would lose a change.</summary>
    private void AdoptSettledAtBirth(long[]? upTo, IEnumerable<(Guid Batch, string Key)> open)
    {
        _settledAtBirth = upTo is null ? null : [.. upTo];
        _openAtBirth = upTo is null ? null : [.. open];
    }

    private static IEnumerable<(Guid Batch, string Key)> Named(BatchOpenElsewhere[]? open) => (open ?? []).Select(static named => (named.Batch, named.Key));

    private static IEnumerable<(Guid Batch, string Key)> Named(Dictionary<string, Guid[]>? open) =>
        (open ?? []).SelectMany(static named => named.Value.Select(batch => (batch, named.Key)));

    /// <summary>
    /// Whether a CRDT change was settled before this leaf was born: its prepare stands no higher than the position, and the names that came
    /// with that position do not have it. Of what another shard logged the donor cannot say that.
    /// </summary>
    private bool WasSettledBeforeBirth(in LatticeMutation prepare, long? offset) =>
        offset is { } at && _settledAtBirth is { } upTo && !IsOtherShards(prepare) && at <= upTo[PartitionOfKey(prepare.Key, upTo.Length)]
        && _openAtBirth?.Contains((prepare.TransactionId, prepare.Key)) != true;

    internal bool WasSettledBeforeBirthForTest(LatticeMutation prepare, long offset) => WasSettledBeforeBirth(prepare, offset);

    /// <summary>
    /// What the donor says of the keys from <paramref name="splitKey"/> on, with the batches it names as <paramref name="open"/>. Nothing if it may
    /// not know one that is open: it was born by a build that did not tell it, or was rebuilt over a gap in the log, or has a name
    /// from its own birth that is not among these. Nor anything of the log partitions of the keys in <paramref name="unnamed"/>.
    /// </summary>
    private long[]? SettledBefore(long[]? readFrom, string splitKey, BatchOpenElsewhere[]? open, IEnumerable<string> unnamed)
    {
        var knowsItsBirth = _settledAtBirth is not null || state.State.BirthReadPositions is not null || string.IsNullOrEmpty(state.State.LowKeyInclusive);
        if (readFrom is null || !knowsItsBirth || state.State.BirthReadPositionsRebuilt)
            return null;

        var named = Named(open).ToHashSet();
        if (Named(StillOpenSinceBirth().ToArray()).Any(own => string.CompareOrdinal(own.Key, splitKey) >= 0 && !named.Contains(own) && !IsTerminalWitnessed(own.Batch, own.Key)))
            return null;

        // What was settled before this leaf's own birth was so before the new leaf's too, also where this leaf has not read on yet.
        long[] settled = [.. readFrom.Select((read, partition) => Math.Max(read, _settledAtBirth?[partition] ?? -1))];
        foreach (var key in unnamed)
            settled[PartitionOfKey(key, settled.Length)] = -1;
        return settled;
    }

    /// <summary>
    /// By key, the oldest prepare of a batch that writes or deletes it and is open, or was so when the key came here. When such a batch ends, it
    /// replaces a row with a newer stamp only if it knows that all in there was prepared before it. So it needs the prepare of every change that the
    /// row still has and that made it newer than itself (issue #7131). One without a stamp needs them all.
    /// </summary>
    private Dictionary<string, HybridLogicalClock> OldestWaiting(BatchOpenElsewhere[]? open)
    {
        Dictionary<string, HybridLogicalClock> oldest = new(StringComparer.Ordinal);
        foreach (var named in (open ?? []).Concat(state.State.BatchesOpenAtBirth ?? []))
        {
            if (named.HasEnded || named.ChangedAt is not null)
                continue;
            var preparedAt = named.DeletedAt ?? named.PreparedAt ?? default;
            if (!oldest.TryGetValue(named.Key, out var known) || preparedAt < known)
                oldest[named.Key] = preparedAt;
        }

        return oldest;
    }

    private bool IsNeeded(Dictionary<string, HybridLogicalClock> waiting, string key, HybridLogicalClock heldAt) =>
        waiting.TryGetValue(key, out var preparedAt) && heldAt > preparedAt && !WasRemovedSince(key, heldAt);

    /// <summary>
    /// The changes that are over and that a batch in <paramref name="waiting"/> needs all the same, for the new leaf to take their prepares in again. Only a
    /// leaf that was born itself has any: on the first one the row's own notes are enough. <see langword="null"/> if they do not all fit.
    /// </summary>
    private BatchOpenElsewhere[]? ChangesStillNeeded(string splitKey, BatchOpenElsewhere[]? open, Dictionary<string, HybridLogicalClock> waiting)
    {
        if (waiting.Count == 0 || string.IsNullOrEmpty(state.State.LowKeyInclusive))
            return [];

        HashSet<(Guid Batch, string Key)> needed = [];
        foreach (var (change, (_, heldAt, _)) in _settledChanges ?? [])
        {
            if (IsNeeded(waiting, change.Key, heldAt))
                needed.Add(change);
        }

        foreach (var (change, heldAt) in _heldBySnapshot ?? [])
        {
            if (IsNeeded(waiting, change.Key, heldAt))
                needed.Add(change);
        }

        // Of one that was open when its key came here and is known no more, nothing says how new the row was.
        needed.UnionWith((_openAtBirth ?? []).Where(own => waiting.ContainsKey(own.Key) && _settledChanges?.ContainsKey(own) != true && _heldBySnapshot?.ContainsKey(own) != true));
        needed.ExceptWith(Named(open));
        needed.RemoveWhere(change => string.CompareOrdinal(change.Key, splitKey) < 0);
        return needed.Any(static change => change.Batch == NotAllNamed) || needed.Sum(static change => BytesOfName(change.Key)) > MaxSettledChangeBytesAtBirth
            ? null
            : [.. needed.Select(static change => new BatchOpenElsewhere(change.Key, change.Batch, null, HasEnded: true))];
    }

    /// <summary>
    /// The donor resumes its division, and may hold a batch as open now that it had not named. Returns whether the leaf no longer knows
    /// what was settled.
    /// </summary>
    private bool ForgetSettledAtBirthUnlessNamed(BatchOpenElsewhere[]? open)
    {
        if (_settledAtBirth is null || Named(open).All(_openAtBirth!.Contains))
            return false;
        AdoptSettledAtBirth(null, []);
        state.State.SettledAtBirth = null;
        return true;
    }
}
