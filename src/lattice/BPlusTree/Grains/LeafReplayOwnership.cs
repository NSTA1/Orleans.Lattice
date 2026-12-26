using Orleans.Lattice.BPlusTree.State;

namespace Orleans.Lattice.BPlusTree.Grains;

/// <summary>
/// The ownership a leaf replays a WAL window under, captured once per replay:
/// the judge that decides which records the leaf applies
/// (<see cref="BPlusLeafGrain.ShouldApplyDuringReplay"/>) together with the
/// <see cref="WalKeyFilter"/> that pushes the same decision down to storage
/// (issue #3565).
/// <para>
/// <b>Why the two are one value.</b> Pushing the filter down is safe only
/// because every record it drops is one the judge would reject. That holds when
/// both are evaluated over the same shard index, key bounds and shard map, and it
/// can fail the moment they are read separately: a range that narrowed between
/// building the filter and judging a slice would let the filter drop a record the
/// judge now owns. Capturing both from one read of the leaf's state makes "a
/// slice is judged by the ownership it was filtered with" true by construction
/// rather than by care at each call site.
/// </para>
/// <para>
/// The filter carries the shard axis only when the judge resolves shard
/// ownership through a shard map. Without one the judge falls back to the
/// record's stamped shard index, which is not part of the routing prefix
/// storage reads, so that axis stays with the judge and the filter constrains
/// the key range alone - a weaker filter, never a wrong one.
/// </para>
/// </summary>
internal readonly struct LeafReplayOwnership
{
    private readonly int? _shardIndex;
    private readonly string? _lowKeyInclusive;
    private readonly string? _highKeyExclusive;
    private readonly ShardMap? _shardMap;

    /// <summary>The map the judge resolves the shard axis by, or <see langword="null"/> for the stamped-index fallback.</summary>
    public ShardMap? Map => _shardMap;

    private LeafReplayOwnership(int? shardIndex, string? lowKeyInclusive, string? highKeyExclusive, ShardMap? shardMap)
    {
        _shardIndex = shardIndex;
        _lowKeyInclusive = lowKeyInclusive;
        _highKeyExclusive = highKeyExclusive;
        _shardMap = shardMap;
        Filter = shardIndex is int shard && shardMap is { Slots.Length: > 0 }
            ? new WalKeyFilter(lowKeyInclusive, highKeyExclusive, shardMap, shard)
            : new WalKeyFilter(lowKeyInclusive, highKeyExclusive);
    }

    /// <summary>
    /// The filter pushed down with every slice this replay reads. Excludes
    /// exactly the key-scoped records <see cref="ShouldApply"/> rejects on
    /// ownership grounds, or a subset of them.
    /// </summary>
    public WalKeyFilter Filter { get; }

    /// <summary>
    /// The shard index the judge resolves the shard axis by when it has no shard map:
    /// each keyed record's stamped <see cref="LatticeMutation.ShardIndex"/> must equal it
    /// (issue #6166). <see langword="null"/> when the judge uses a map, which the
    /// <see cref="Filter"/> carries, or the leaf has no shard. A record stamped for
    /// another shard is one the judge rejects, so a WAL shard may pass it unread.
    /// </summary>
    public int? StampedShard => _shardMap is { Slots.Length: > 0 } ? null : _shardIndex;

    /// <summary>
    /// Captures the leaf's current ownership from its persisted state and the
    /// replay's resolved shard map.
    /// </summary>
    /// <param name="state">The leaf's persisted state.</param>
    /// <param name="replayShardMap">The routing map the replay resolved, or <see langword="null"/> for the stamped-index fallback.</param>
    public static LeafReplayOwnership Capture(LeafNodeState state, ShardMap? replayShardMap)
    {
        ArgumentNullException.ThrowIfNull(state);
        return new LeafReplayOwnership(
            state.ShardIndex,
            state.LowKeyInclusive,
            state.HighKeyExclusive,
            replayShardMap);
    }

    /// <summary>
    /// The replay judgement for <paramref name="mutation"/>, over the captured
    /// ownership: <see cref="BPlusLeafGrain.ShouldApplyDuringReplay"/>.
    /// </summary>
    public bool ShouldApply(in LatticeMutation mutation) =>
        BPlusLeafGrain.ShouldApplyDuringReplay(
            mutation, _shardIndex, _lowKeyInclusive, _highKeyExclusive, _shardMap);

    /// <summary>
    /// Whether <paramref name="mutation"/> is a <see cref="MutationKind.DeleteRange"/>
    /// whose <c>[start, end)</c> cannot intersect the captured
    /// <c>[low, high)</c> key range (issue #3601). Such a range delete is a
    /// no-op on this leaf by construction: the judge drops every Set outside
    /// the range, so no key the delete could tombstone is ever replayed into
    /// the cache. Replay therefore consumes it without deferring, recording, or
    /// applying it, instead of spending a durable unresolved-work ledger slot
    /// (or, at the cap, arming the in-memory flush clamp) on a range the leaf
    /// can never own. Tests key-range overlap only; the shard axis and saga
    /// terminals are untouched.
    /// </summary>
    public bool IsDisjointRangeDelete(in LatticeMutation mutation) =>
        mutation.Kind == MutationKind.DeleteRange
        && (!RangeOverlaps(mutation.Key, mutation.EndExclusiveKey, _lowKeyInclusive, _highKeyExclusive)
            || OwnedPart(mutation).MatchedKeys is { Count: 0 });

    /// <summary>
    /// <paramref name="mutation"/> with only those of its listed keys that this leaf owns, by the rule for a
    /// single delete. Every leaf reads a range delete's record, and it is the single deletes of the keys it
    /// lists (issue #7057). Without a shard map, another shard's record keeps every key in the leaf's range:
    /// the leaf decides by its rows. A record without a list is returned as it is.
    /// </summary>
    public LatticeMutation OwnedPart(in LatticeMutation mutation)
    {
        if (mutation.Kind != MutationKind.DeleteRange || mutation.MatchedKeys is not { } keys)
            return mutation;

        List<string>? owned = null;
        var recordShard = _shardMap is null && _shardIndex is { } own ? own : mutation.ShardIndex;
        for (var i = 0; i < keys.Count; i++)
        {
            var isOwned = BPlusLeafGrain.OwnsKeyDuringReplay(
                keys[i], recordShard, _shardIndex, _lowKeyInclusive, _highKeyExclusive, _shardMap);
            if (!isOwned && owned is null)
                owned = [.. keys.Take(i)];
            else if (isOwned)
                owned?.Add(keys[i]);
        }

        return owned is null ? mutation : mutation with { MatchedKeys = owned };
    }

    /// <summary>
    /// Whether the half-open ranges <c>[<paramref name="startInclusive"/>, <paramref name="endExclusive"/>)</c>
    /// and <c>[<paramref name="lowInclusive"/>, <paramref name="highExclusive"/>)</c>
    /// share at least one key under ordinal ordering. A <see langword="null"/>
    /// bound is unbounded on that side, so a <see langword="null"/>
    /// <paramref name="endExclusive"/> is treated conservatively as overlapping
    /// everything above <paramref name="startInclusive"/>.
    /// </summary>
    internal static bool RangeOverlaps(
        string startInclusive,
        string? endExclusive,
        string? lowInclusive,
        string? highExclusive)
    {
        var lower = lowInclusive is null || string.CompareOrdinal(startInclusive, lowInclusive) >= 0
            ? startInclusive
            : lowInclusive;
        var upper = endExclusive is null
            ? highExclusive
            : highExclusive is null || string.CompareOrdinal(endExclusive, highExclusive) <= 0
                ? endExclusive
                : highExclusive;
        return upper is null || string.CompareOrdinal(lower, upper) < 0;
    }
}
